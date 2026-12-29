/*
 * lws-api-test-ws-validity
 *
 * Written in 2010-2026 by Andy Green <andy@warmcat.com>
 *
 * This file is made available under the Creative Commons CC0 1.0
 * Universal Public Domain Dedication.
 *
 * Tests which ws peers the validity check (lws_retry_bo_t) hangs up on.  A
 * server that pings after 2s and hangs up after 4s sends to several clients of
 * the same process at once:
 *
 *  - "big" and "small" are sent as much as their sockets take, and read slowly,
 *    for much longer than the hangup time.  The PING waits behind what was sent
 *    before it, for longer than there is to answer it (on Linux, where a socket
 *    on localhost holds about 2MB).  They must not be hung up on: with messages
 *    much bigger than what is sent at once, which go in parts, and with
 *    messages that always go whole.  For the big ones the server has to hear
 *    with LWS_CALLBACK_WS_TX_PROGRESS that their parts go.
 *
 *  - "stopped" is sent as much, reads some of it, then nothing any more: it must
 *    be hung up on, though not before it stopped.
 *
 *  - "gone" never reads, and is sent little: the socket still has room for it
 *    when the hangup is due, which says nothing about the client.  The messages
 *    are big enough for lws to send them in two parts.
 */

#include <libwebsockets.h>
#include <string.h>
#include <signal.h>

#define PING_SECS	2
#define HANGUP_SECS	4
/* lws tries for so long to flush before it closes a full connection */
#define FLUSH_SECS	5

#define TICK_US		(20 * LWS_US_PER_MS)
#define TICK_BYTES	(10 * 1024)		/* 0.5MB/s */

#define SLOW_READS	(6 * 1024 * 1024)	/* 12s */
#define STOP_AFTER	(2 * 1024 * 1024)

static const struct leg {
	const char	*name;
	size_t		msg;		/* bytes in each message */
	size_t		reads;		/* the client stops after so many */
	lws_usec_t	interval;	/* between the messages, 0: at once */
	int		survives;
} legs[] = {
	{ "big",	512 * 1024,	SLOW_READS,	0, 1 },
	{ "small",	1024,		SLOW_READS,	0, 1 },
	{ "stopped",	512 * 1024,	STOP_AFTER,	0, 0 },
	{ "gone",	20 * 1024,	0,		200 * LWS_US_PER_MS, 0 },
};

static struct conn {
	const struct leg	*leg;

	/* the server's end */
	lws_sorted_usec_list_t	sul_send;
	struct lws		*wsi_srv;
	int			due;		/* a message is to go */
	size_t			sent;
	size_t			progress;
	lws_usec_t		us_closed;
	char			cause[64];

	/* the client's end */
	lws_sorted_usec_list_t	sul_read;
	struct lws		*wsi_cli;
	size_t			got;
	size_t			tick_got;
	lws_usec_t		us_last;	/* when it took something last */

	int			done;
} conns[LWS_ARRAY_SIZE(legs)];

static const lws_retry_bo_t policy_srv = {
	.secs_since_valid_ping		= PING_SECS,
	.secs_since_valid_hangup	= HANGUP_SECS,
}, policy_cli = {
	/* the client isn't to end anything here */
	.secs_since_valid_ping		= 1000,
	.secs_since_valid_hangup	= 1010,
};

static uint8_t buf[LWS_PRE + 512 * 1024];
static struct lws_context *context;
static lws_sorted_usec_list_t sul_timeout;
static int result = 1, open_legs = LWS_ARRAY_SIZE(legs), bad;

static void
finish(void)
{
	lws_default_loop_exit(context);
	/* the loop only looks at that after its next event */
	lws_cancel_service(context);
}

static void
leg_done(struct conn *c, const char *problem)
{
	if (c->done)
		return;

	c->done = 1;
	if (problem)
		bad = 1;

	lwsl_user("%s: %s: %s (sent %lu, got %lu, progress %lu, cause '%s')\n",
		  __func__, c->leg->name, problem ? problem : "ok",
		  (unsigned long)c->sent, (unsigned long)c->got,
		  (unsigned long)c->progress, c->cause);

	if (!--open_legs) {
		result = bad;
		finish();
	}
}

static void
sul_timeout_cb(lws_sorted_usec_list_t *sul)
{
	size_t n;

	for (n = 0; n < LWS_ARRAY_SIZE(conns); n++)
		leg_done(&conns[n], "timed out");
}

static void
sul_send_cb(lws_sorted_usec_list_t *sul)
{
	struct conn *c = lws_container_of(sul, struct conn, sul_send);

	c->due = 1;
	if (c->wsi_srv)
		lws_callback_on_writable(c->wsi_srv);
}

static void
sul_read_cb(lws_sorted_usec_list_t *sul)
{
	struct conn *c = lws_container_of(sul, struct conn, sul_read);

	if (!c->wsi_cli || c->got >= c->leg->reads)
		return;

	c->tick_got = 0;
	lws_rx_flow_control(c->wsi_cli, 1);
	lws_sul_schedule(context, 0, &c->sul_read, sul_read_cb, TICK_US);
}

static void
server_closed(struct conn *c)
{
	lws_usec_t quiet;

	c->us_closed = lws_now_usecs();
	c->wsi_srv = NULL;
	lws_sul_cancel(&c->sul_send);

	if (c->leg->survives) {
		if (c->got < c->leg->reads)
			leg_done(c, "hung up on though it was reading");
		return;
	}

	if (!strstr(c->cause, "validity")) {
		leg_done(c, "ended by something else");
		return;
	}

	/*
	 * Not before the hangup time is over since the client took something,
	 * less what its socket still took by itself, and with room for a busy
	 * machine, soon after
	 */
	quiet = c->us_closed - c->us_last;
	if (quiet < (HANGUP_SECS - 1) * LWS_US_PER_SEC)
		leg_done(c, "hung up on too early");
	else
		if (quiet > (PING_SECS + HANGUP_SECS + FLUSH_SECS + 3) *
							LWS_US_PER_SEC)
			leg_done(c, "hung up on too late");
		else
			leg_done(c, NULL);
}

static int
callback_srv(struct lws *wsi, enum lws_callback_reasons reason,
	     void *user, void *in, size_t len)
{
	struct conn **pc = (struct conn **)user, *c = pc ? *pc : NULL;
	char uri[8];

	switch (reason) {
	case LWS_CALLBACK_FILTER_PROTOCOL_CONNECTION:
		if (lws_hdr_copy(wsi, uri, sizeof(uri), WSI_TOKEN_GET_URI) != 2)
			return -1;
		*pc = &conns[(uri[1] - '0') % (int)LWS_ARRAY_SIZE(conns)];
		break;

	case LWS_CALLBACK_ESTABLISHED:
		c->wsi_srv = wsi;
		c->us_last = lws_now_usecs();
		c->due = 1;
		lws_callback_on_writable(wsi);
		break;

	case LWS_CALLBACK_SERVER_WRITEABLE:
		/* lws also gives us one when a partial send has gone */
		if (!c->due)
			break;

		if (lws_write(wsi, &buf[LWS_PRE], c->leg->msg,
			      LWS_WRITE_BINARY) < (int)c->leg->msg)
			return -1;
		c->sent += c->leg->msg;

		if (c->leg->interval) {
			c->due = 0;
			lws_sul_schedule(context, 0, &c->sul_send, sul_send_cb,
					 c->leg->interval);
		} else
			lws_callback_on_writable(wsi);
		break;

	case LWS_CALLBACK_WS_TX_PROGRESS:
		if (!len)
			bad = 1;
		c->progress += len;
		break;

	case LWS_CALLBACK_CLOSED:
		lws_wsi_close_cause(wsi, c->cause, sizeof(c->cause));
		server_closed(c);
		break;

	default:
		break;
	}

	return 0;
}

static int
callback_cli(struct lws *wsi, enum lws_callback_reasons reason,
	     void *user, void *in, size_t len)
{
	struct conn *c = (struct conn *)lws_get_opaque_user_data(wsi);

	switch (reason) {
	case LWS_CALLBACK_CLIENT_ESTABLISHED:
		c->wsi_cli = wsi;
		lws_rx_flow_control(wsi, 0);
		sul_read_cb(&c->sul_read);
		break;

	case LWS_CALLBACK_CLIENT_RECEIVE:
		c->got += len;
		c->tick_got += len;
		c->us_last = lws_now_usecs();

		if (c->tick_got >= TICK_BYTES || c->got >= c->leg->reads)
			lws_rx_flow_control(wsi, 0);

		if (c->leg->survives && c->got >= c->leg->reads)
			leg_done(c, c->leg->msg > sizeof(buf) / 2 &&
				    !c->progress ? "no progress reported" :
						   NULL);
		break;

	case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
		leg_done(c, in ? (const char *)in : "connection error");
		/* fallthru */
	case LWS_CALLBACK_CLIENT_CLOSED:
		c->wsi_cli = NULL;
		lws_sul_cancel(&c->sul_read);
		break;

	default:
		break;
	}

	return 0;
}

static const struct lws_protocols protocols_srv[] = {
	{ "validity", callback_srv, sizeof(struct conn *), 4096, 0, NULL, 0 },
	LWS_PROTOCOL_LIST_TERM
};

static const struct lws_protocols protocols_cli[] = {
	{ "validity", callback_cli, 0, 4096, 0, NULL, 0 },
	LWS_PROTOCOL_LIST_TERM
};

static void
sigint_handler(int sig)
{
	lws_default_loop_exit(context);
}

int main(int argc, const char **argv)
{
	struct lws_context_creation_info info;
	const char *p, *server = "127.0.0.1";
	struct lws_client_connect_info i;
	struct lws_vhost *vh;
	int n = 0, port = 7681;
	size_t m;

	lws_context_info_defaults(&info, NULL);
	info.fd_limit_per_thread = 0;
	lws_cmdline_option_handle_builtin(argc, argv, &info);

	if ((p = lws_cmdline_option(argc, argv, "-p")))
		port = atoi(p);
	if ((p = lws_cmdline_option(argc, argv, "--server")))
		server = p;

	signal(SIGINT, sigint_handler);

	lwsl_user("LWS API selftest: ws validity and slow peers\n");

	info.options = LWS_SERVER_OPTION_EXPLICIT_VHOSTS;
	/* also how long a Close that nobody reads is waited on */
	info.timeout_secs = 2;

	context = lws_create_context(&info);
	if (!context) {
		lwsl_err("lws init failed\n");
		return 1;
	}

	info.port = port;
	info.vhost_name = "srv";
	info.protocols = protocols_srv;
	info.retry_and_idle_policy = &policy_srv;
	if (!lws_create_vhost(context, &info)) {
		lwsl_err("Failed to create server vhost\n");
		goto bail;
	}

	info.port = CONTEXT_PORT_NO_LISTEN;
	info.vhost_name = "cli";
	info.protocols = protocols_cli;
	info.retry_and_idle_policy = &policy_cli;
	vh = lws_create_vhost(context, &info);
	if (!vh) {
		lwsl_err("Failed to create client vhost\n");
		goto bail;
	}

	for (m = 0; m < LWS_ARRAY_SIZE(legs); m++) {
		char path[3];

		conns[m].leg = &legs[m];
		lws_snprintf(path, sizeof(path), "/%d", (int)m);

		memset(&i, 0, sizeof(i));
		i.context = context;
		i.vhost = vh;
		i.address = i.host = i.origin = server;
		i.port = port;
		i.path = path;
		i.protocol = i.local_protocol_name = "validity";
		i.retry_and_idle_policy = &policy_cli;
		i.opaque_user_data = &conns[m];

		/* a failure comes as LWS_CALLBACK_CLIENT_CONNECTION_ERROR */
		(void)lws_client_connect_via_info(&i);
	}

	lws_sul_schedule(context, 0, &sul_timeout, sul_timeout_cb,
			 40 * LWS_US_PER_SEC);

	while (n >= 0)
		n = lws_service(context, 0);

bail:
	lws_sul_cancel(&sul_timeout);
	lws_context_destroy(context);

	lwsl_user("Completed: %s\n", result ? "FAIL" : "PASS");

	return result;
}
