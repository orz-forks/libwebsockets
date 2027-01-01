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
 *
 *  - "tail" is sent less than its socket holds, all at once, and takes longer
 *    than the hangup time to read it.  The server only learns from the kernel
 *    that it does.
 *
 *  - "bursts" is sent the same, and reads a lot of it every 3s.  Between the PING
 *    and the hangup, it would be 2s later, it takes nothing: that it did shortly
 *    before the PING has to count.
 *
 *  - "caught-up" is slow at first, but its system has it all before the PING.  It
 *    reads the last bit, and so the PING, only after the hangup time is over since
 *    the connection began, but not since its system had it all.  This one is on a
 *    vhost with longer times, or it could not be slow for long enough before.
 *
 *  - "dozing" does the same, but it never reads that last bit: it must be hung
 *    up on.
 *
 *  - "closing" gets some, then after the PING the rest and a CLOSE.  It reads
 *    the CLOSE much later than .timeout_secs, and has to get to answer it.  The
 *    validity check must not end that either, also not after the late PONG.
 *    Before the last bit, that its system has by then, it rests for longer than
 *    .timeout_secs, too.
 *
 *  - "deserted" does too, but it stops reading: that must end the wait.
 *
 *  - "mute" stops before that last bit: the wait for it has to end as well.
 *
 *  - "plain" goes on reading, but the server closes without asking to wait for
 *    that with lws_ws_close_wait(): it has .timeout_secs from the CLOSE.
 *
 * Other clients send to the server, which reads:
 *
 *  - "upload" sends as much as its socket takes, and the server reads that
 *    slowly.  The PONG waits behind it for longer than there is to answer, so
 *    what the server receives has to do.
 *
 *  - "sparse" never answers the PING, and sends a little now and then: once
 *    before the PING is due, then again after the hangup time is over since the
 *    server started to count, but not since it received something last.
 *
 *  - "silent" never answers either, and at some point sends nothing any more: it
 *    must be hung up on, though not before.
 */

#include <libwebsockets.h>
#include <string.h>
#include <signal.h>

#define PING_SECS	2
#define HANGUP_SECS	4
/* for "caught-up" and "dozing" */
#define LATE_PING_SECS	5
#define LATE_HANGUP_SECS 8
/* lws tries for so long to flush before it closes a full connection */
#define FLUSH_SECS	5

#define TICK_US		(20 * LWS_US_PER_MS)
#define TICK_BYTES	(10 * 1024)		/* 0.5MB/s */

#define SLOW_READS	(6 * 1024 * 1024)	/* 12s */
#define STOP_AFTER	(2 * 1024 * 1024)

/* a socket on localhost takes this at once on Linux, elsewhere a part waits */
#define TAIL		(1536 * 1024)		/* 11s */
#define TAIL_TICK_US	(50 * LWS_US_PER_MS)
#define TAIL_TICK_BYTES	(4 * 1024)		/* 0.14MB/s with what is under way */

/* "bursts": first at BURST_FIRST_US, then every BURST_US */
#define BURST_FIRST_US	(1500 * LWS_US_PER_MS)
#define BURST_US	(3 * LWS_US_PER_SEC)
#define BURST_BYTES	(512 * 1024)

/* "caught-up": all but the last bit at LATE_FIRST_US, that LATE_US later */
#define LATE_FIRST_US	(3700 * LWS_US_PER_MS)
#define LATE_US		(6500 * LWS_US_PER_MS)
/* fits into the buffer of the client's socket */
#define LAST		(32 * 1024)

/* what the server sends at once before it closes, the rest comes later */
#define CLOSE_FIRST	(1024 * 1024)
#define CLOSE_LATER_US	(2500 * LWS_US_PER_MS)
#define CLOSE_TAIL	(2 * 1024 * 1024)	/* 15s */
#define CLOSE_REST_US	(5 * LWS_US_PER_SEC)

/* how long the server waits for the answer to its CLOSE */
#define CLOSE_SECS	2

enum { STAYS, CLOSES_PATIENTLY, CLOSES_PLAINLY };

static const struct leg {
	const char	*name;
	size_t		msg;		/* bytes in each message */
	size_t		reads;		/* the reader stops after so many */
	lws_usec_t	interval[2];	/* between the messages, 0: at once */
	int		survives;
	int		upload;		/* the client sends, the server reads */
	int		mute;		/* the client answers no PING */
	size_t		tail;		/* it is sent no more than this... */
	int		closes;		/* ... then the server does this */
	int		bursts;
	int		late;		/* on the vhost with longer times */
} legs[] = {
	{ "big",	512 * 1024,	SLOW_READS,	{ 0, 0 }, 1, 0, 0,
		0, STAYS, 0, 0 },
	{ "small",	1024,		SLOW_READS,	{ 0, 0 }, 1, 0, 0,
		0, STAYS, 0, 0 },
	{ "stopped",	512 * 1024,	STOP_AFTER,	{ 0, 0 }, 0, 0, 0,
		0, STAYS, 0, 0 },
	{ "gone",	20 * 1024,	0,
		{ 200 * LWS_US_PER_MS, 200 * LWS_US_PER_MS }, 0, 0, 0,
		0, STAYS, 0, 0 },
	{ "tail",	512 * 1024,	TAIL,		{ 0, 0 }, 1, 0, 0,
		TAIL, STAYS, 0, 0 },
	{ "bursts",	512 * 1024,	TAIL,		{ 0, 0 }, 1, 0, 0,
		TAIL, STAYS, 1, 0 },
	{ "caught-up",	512 * 1024,	TAIL,		{ 0, 0 }, 1, 0, 0,
		TAIL, STAYS, 0, 1 },
	{ "dozing",	512 * 1024,	TAIL - LAST,	{ 0, 0 }, 0, 0, 0,
		TAIL, STAYS, 0, 1 },
	{ "closing",	512 * 1024,	CLOSE_TAIL,	{ 0, 0 }, 1, 0, 0,
		CLOSE_TAIL, CLOSES_PATIENTLY, 0, 0 },
	{ "deserted",	512 * 1024,	CLOSE_FIRST,	{ 0, 0 }, 0, 0, 0,
		CLOSE_TAIL, CLOSES_PATIENTLY, 0, 0 },
	{ "mute",	512 * 1024,	CLOSE_TAIL - LAST, { 0, 0 }, 0, 0, 0,
		CLOSE_TAIL, CLOSES_PATIENTLY, 0, 0 },
	{ "plain",	512 * 1024,	CLOSE_TAIL,	{ 0, 0 }, 0, 0, 0,
		CLOSE_TAIL, CLOSES_PLAINLY, 0, 0 },
	{ "upload",	512 * 1024,	SLOW_READS,	{ 0, 0 }, 1, 1, 0,
		0, STAYS, 0, 0 },
	{ "sparse",	100,		6 * 100,
		{ 1500 * LWS_US_PER_MS, 3200 * LWS_US_PER_MS }, 1, 1, 1,
		0, STAYS, 0, 0 },
	{ "silent",	100,		15 * 100,
		{ 200 * LWS_US_PER_MS, 200 * LWS_US_PER_MS }, 0, 1, 1,
		0, STAYS, 0, 0 },
};

static struct conn {
	const struct leg	*leg;

	/* the end that sends */
	lws_sorted_usec_list_t	sul_send;
	struct lws		*wsi_tx;
	int			due;		/* a message is to go */
	int			paused;		/* before the rest and CLOSE */
	int			rested;		/* before the last bit */
	size_t			sent;
	size_t			progress;

	/* the end that reads */
	lws_sorted_usec_list_t	sul_read;
	struct lws		*wsi_rx;
	size_t			got;
	size_t			tick_got;
	lws_usec_t		us_last;	/* when it took something last, or
						 * when a "plain" one was closed */

	/* the server's end */
	lws_usec_t		us_closed;
	char			cause[64];

	int			done;
} conns[LWS_ARRAY_SIZE(legs)];

static const lws_retry_bo_t policy_srv = {
	.secs_since_valid_ping		= PING_SECS,
	.secs_since_valid_hangup	= HANGUP_SECS,
}, policy_late = {
	.secs_since_valid_ping		= LATE_PING_SECS,
	.secs_since_valid_hangup	= LATE_HANGUP_SECS,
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
	if (c->wsi_tx)
		lws_callback_on_writable(c->wsi_tx);
}

static void
send_later(struct conn *c)
{
	lws_sul_schedule(context, 0, &c->sul_send, sul_send_cb,
			 c->leg->interval[(c->sent / c->leg->msg) & 1]);
}

static int
send_one(struct conn *c, struct lws *wsi)
{
	/*
	 * lws also gives us a writeable when a partial send has gone, and the
	 * end that reads gets one with its PING or PONG
	 */
	if (!c->due || wsi != c->wsi_tx)
		return 0;

	if (c->leg->closes && c->sent == CLOSE_FIRST && !c->paused) {
		c->paused = 1;
		c->due = 0;
		lws_sul_schedule(context, 0, &c->sul_send, sul_send_cb,
				 CLOSE_LATER_US);
		return 0;
	}

	if (c->leg->tail && c->sent >= c->leg->tail) {
		c->due = 0;
		if (!c->leg->closes)
			return 0;
		if (c->leg->closes == CLOSES_PATIENTLY)
			lws_ws_close_wait(wsi, LWS_WS_CLOSE_WAIT_TX);
		else
			c->us_last = lws_now_usecs();
		lws_close_reason(wsi, LWS_CLOSE_STATUS_NORMAL, NULL, 0);
		return -1;
	}

	if (lws_write(wsi, &buf[LWS_PRE], c->leg->msg, LWS_WRITE_BINARY) <
							(int)c->leg->msg)
		return -1;
	c->sent += c->leg->msg;

	if (!c->leg->interval[0]) {
		lws_callback_on_writable(wsi);
		return 0;
	}

	c->due = 0;
	if (!c->leg->upload || c->sent < c->leg->reads)
		send_later(c);

	return 0;
}

static void
sul_read_cb(lws_sorted_usec_list_t *sul)
{
	struct conn *c = lws_container_of(sul, struct conn, sul_read);

	if (!c->wsi_rx || c->got >= c->leg->reads)
		return;

	if (c->leg->closes == CLOSES_PATIENTLY && !c->rested &&
	    c->got >= CLOSE_TAIL - LAST) {
		c->rested = 1;
		lws_sul_schedule(context, 0, &c->sul_read, sul_read_cb,
				 CLOSE_REST_US);
		return;
	}

	c->tick_got = 0;
	lws_rx_flow_control(c->wsi_rx, 1);
	if (c->leg->late) {
		lws_sul_schedule(context, 0, &c->sul_read, sul_read_cb, LATE_US);
		return;
	}
	lws_sul_schedule(context, 0, &c->sul_read, sul_read_cb,
			 c->leg->bursts ? BURST_US :
			 /* the wait for "mute" depends on how slow it was */
			 c->leg->tail && c->leg->reads != CLOSE_TAIL - LAST ?
						TAIL_TICK_US : TICK_US);
}

static void
received(struct conn *c, struct lws *wsi, size_t len)
{
	c->got += len;
	c->tick_got += len;
	if (c->leg->closes != CLOSES_PLAINLY)
		c->us_last = lws_now_usecs();

	/* a server goes on reading, to find that nothing more comes */
	if (c->tick_got >= (size_t)(c->leg->late ? TAIL - LAST :
				    c->leg->bursts ? BURST_BYTES :
				    c->leg->tail ? TAIL_TICK_BYTES :
						   TICK_BYTES) ||
	    (!c->leg->upload && c->got >= c->leg->reads))
		lws_rx_flow_control(wsi, 0);

	if (c->leg->closes && c->leg->survives) {
		/* it is done when it has read the CLOSE as well */
		if (c->got >= c->leg->reads)
			lws_rx_flow_control(wsi, 1);
		return;
	}

	if (!c->leg->survives || c->got < c->leg->reads)
		return;

	/* a hangup starts with a CLOSE, and the reader may get all before it */
	lws_wsi_close_cause(c->leg->upload ? c->wsi_rx : c->wsi_tx, c->cause,
			    sizeof(c->cause));
	leg_done(c, c->cause[0] ? "being hung up on" :
		    !c->leg->upload && c->leg->msg > sizeof(buf) / 2 &&
			    !c->progress ? "no progress reported" : NULL);
}

static void
server_closed(struct conn *c)
{
	lws_usec_t quiet;
	int most;

	c->us_closed = lws_now_usecs();
	if (c->leg->upload) {
		c->wsi_rx = NULL;
		lws_sul_cancel(&c->sul_read);
	} else {
		c->wsi_tx = NULL;
		lws_sul_cancel(&c->sul_send);
	}

	if (c->leg->survives) {
		if (c->got < c->leg->reads || c->leg->closes)
			leg_done(c, c->leg->upload ?
					"hung up on though it was sending" :
					"hung up on though it was reading");
		return;
	}

	/* the cause of one that the server closes is that */
	if (!c->leg->closes && !strstr(c->cause, "validity")) {
		leg_done(c, "ended by something else");
		return;
	}

	/*
	 * Not before the hangup time is over since the reader took something,
	 * less what its socket still took by itself, and with room for a busy
	 * machine, soon after
	 */
	quiet = c->us_closed - c->us_last;
	most = PING_SECS + HANGUP_SECS + FLUSH_SECS;
	if (c->leg->late)
		most = LATE_HANGUP_SECS + 2 + CLOSE_SECS;
	if (c->leg->closes)
		most = CLOSE_SECS;
	if (c->leg->reads == CLOSE_TAIL - LAST)
		/* three times as long as it took the rest, 6s */
		most = 24;
	if (quiet < ((c->leg->closes ? CLOSE_SECS : HANGUP_SECS) - 1) *
							LWS_US_PER_SEC)
		leg_done(c, "hung up on too early");
	else
		if (quiet > (most + 3) * LWS_US_PER_SEC)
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
		*pc = &conns[(uri[1] - 'a') % (int)LWS_ARRAY_SIZE(conns)];
		break;

	case LWS_CALLBACK_ESTABLISHED:
		c->us_last = lws_now_usecs();
		if (c->leg->upload) {
			c->wsi_rx = wsi;
			sul_read_cb(&c->sul_read);
			break;
		}
		c->wsi_tx = wsi;
		c->due = 1;
		lws_callback_on_writable(wsi);
		break;

	case LWS_CALLBACK_SERVER_WRITEABLE:
		return send_one(c, wsi);

	case LWS_CALLBACK_RECEIVE:
		received(c, wsi, len);
		break;

	case LWS_CALLBACK_WS_TX_PROGRESS:
		if (!len)
			bad = 1;
		c->progress += len;
		break;

	case LWS_CALLBACK_WS_PEER_CLOSE_ACK:
		if (c->leg->survives)
			leg_done(c, c->got < c->leg->reads ? "answered early" :
							     NULL);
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
		if (c->leg->upload) {
			c->wsi_tx = wsi;
			if (c->leg->mute)
				lws_rx_flow_control(wsi, 0);
			send_later(c);
			break;
		}
		c->wsi_rx = wsi;
		lws_rx_flow_control(wsi, 0);
		if (c->leg->bursts || c->leg->late)
			lws_sul_schedule(context, 0, &c->sul_read, sul_read_cb,
					 c->leg->late ? LATE_FIRST_US :
							BURST_FIRST_US);
		else
			sul_read_cb(&c->sul_read);
		break;

	case LWS_CALLBACK_CLIENT_WRITEABLE:
		return send_one(c, wsi);

	case LWS_CALLBACK_CLIENT_RECEIVE:
		received(c, wsi, len);
		break;

	case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
		leg_done(c, in ? (const char *)in : "connection error");
		/* fallthru */
	case LWS_CALLBACK_CLIENT_CLOSED:
		if (c->leg->upload) {
			c->wsi_tx = NULL;
			lws_sul_cancel(&c->sul_send);
		} else {
			c->wsi_rx = NULL;
			lws_sul_cancel(&c->sul_read);
		}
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
	info.timeout_secs = CLOSE_SECS;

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

	info.vhost_name = "late";
	info.retry_and_idle_policy = &policy_late;
	if (!lws_create_vhost(context, &info)) {
		lwsl_err("Failed to create the second server vhost\n");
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
		lws_snprintf(path, sizeof(path), "/%c", (int)('a' + m));

		memset(&i, 0, sizeof(i));
		i.context = context;
		i.vhost = vh;
		i.address = i.origin = server;
		/* picks the vhost */
		i.host = legs[m].late ? "late" : "srv";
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
