/*
 * lws-api-test-h1-client-conns
 *
 * This file is made available under the Creative Commons CC0 1.0
 * Universal Public Domain Dedication.
 *
 * h1 client requests that share connections (LCCSCF_PIPELINE) wait for each
 * other on a single one by default.  With .client_h1_parallel one that finds
 * them all busy opens another, and still goes on one that is free.  This counts
 * the connections, against responses that never end too.
 *
 * The "server" is a raw tcp fixture that answers by the request's path:
 *
 *  - /hold: a response whose body never ends
 *  - /ok:   a whole response, on a connection it keeps
 *  - /last: a whole response that says "Connection: close", and closes
 *  - /1.0:  one that says so too, and whose body never ends
 *
 * A leg passes if just the expected ones are answered QUIET_MS after its start.
 */

#include <libwebsockets.h>
#include <string.h>
#include <signal.h>

#define QUIET_MS		300
#define MAX_REQ			8
#define ROUND			3

enum {
	AT_ONCE,	/* start all requests back to back */
	IN_COMPLETED,	/* each from the last one's COMPLETED callback */
	AFTER_COMPLETED,	/* each from the event loop after that */
	IN_ROUNDS	/* ROUND at once, the next ones when all are answered */
};

struct leg {
	const char	*name;
	const char	*paths[MAX_REQ];
	uint8_t		parallel;
	uint8_t		start;
	uint8_t		answered;
	uint8_t		accepted;	/* connections the fixture had */
	uint8_t		refused;	/* nobody listens: all must fail */
};

static const struct leg legs[] = {
	{ "by default all wait on the one connection",
	  { "/hold", "/ok", "/ok" }, 0, AT_ONCE, 0, 1, 0 },
	{ "by default all go on the one connection",
	  { "/ok", "/ok", "/ok" }, 0, AT_ONCE, 3, 1, 0 },
	{ "parallel: busy connections are not waited for",
	  { "/hold", "/ok", "/hold", "/ok" }, 1, AT_ONCE, 2, 4, 0 },
	{ "parallel: the next request goes on the idle connection",
	  { "/ok", "/ok", "/ok", "/ok" }, 1, AFTER_COMPLETED, 4, 1, 0 },
	{ "parallel: one made as the last completes goes on its connection",
	  { "/ok", "/ok", "/ok", "/ok" }, 1, IN_COMPLETED, 4, 1, 0 },
	{ "parallel: but not on one that ends then",
	  { "/ok", "/last", "/ok", "/ok" }, 1, IN_COMPLETED, 4, 2, 0 },
	{ "parallel: all that were busy are used again",
	  { "/ok", "/ok", "/ok", "/ok", "/ok", "/ok" }, 1, IN_ROUNDS, 6, 3, 0 },
	{ "parallel: a server that keeps no connection",
	  { "/1.0", "/1.0", "/1.0", "/1.0" }, 1, AT_ONCE, 0, 4, 0 },
	{ "parallel: no connection can be made",
	  { "/ok", "/ok", "/ok", "/ok" }, 1, AT_ONCE, 0, 0, 1 },
};

struct fx_pss {
	char		rx[2048];
	size_t		rxlen;
	const char	*tx;
	uint8_t		close;
};

struct req {
	struct lws	*wsi;
	uint8_t		completed;
	uint8_t		failed;
};

static struct req reqs[MAX_REQ];
static struct lws_context *context;
static struct lws_vhost *vh_cli;
static lws_sorted_usec_list_t sul_next, sul_quiet, sul_start;
static int result, cur = -1, failures, port = 7681, accepted, started,
	   completed;
static const char *server_addr = "127.0.0.1";

static const char * const resp_hold =
	"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\npart\r\n",
		  * const resp_10 =
	"HTTP/1.0 200 OK\r\n\r\npart",
		  * const resp_ok =
	"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
		  * const resp_last =
	"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok";

static int
callback_fx(struct lws *wsi, enum lws_callback_reasons reason, void *user,
	    void *in, size_t len)
{
	struct fx_pss *p = (struct fx_pss *)user;
	uint8_t buf[LWS_PRE + 256];
	size_t n;

	switch (reason) {
	case LWS_CALLBACK_RAW_ADOPT:
		accepted++;
		break;

	case LWS_CALLBACK_RAW_RX:
		if (p->rxlen + len >= sizeof(p->rx)) {
			lwsl_err("%s: fixture rx overflow\n", __func__);
			return -1;
		}
		memcpy(p->rx + p->rxlen, in, len);
		p->rxlen += len;
		p->rx[p->rxlen] = '\0';

		/* one request at a time: h1 clients of ours don't pipeline */
		if (!strstr(p->rx, "\r\n\r\n"))
			break;
		p->rxlen = 0;

		p->tx = resp_ok;
		if (!strncmp(p->rx, "GET /hold ", 10))
			p->tx = resp_hold;
		if (!strncmp(p->rx, "GET /1.0 ", 9))
			p->tx = resp_10;
		if (!strncmp(p->rx, "GET /last ", 10)) {
			p->tx = resp_last;
			p->close = 1;
		}
		lws_callback_on_writable(wsi);
		break;

	case LWS_CALLBACK_RAW_WRITEABLE:
		if (!p->tx)
			return p->close ? -1 : 0;
		n = strlen(p->tx);
		memcpy(buf + LWS_PRE, p->tx, n);
		p->tx = NULL;
		if (lws_write(wsi, buf + LWS_PRE, n, LWS_WRITE_RAW) != (int)n)
			return -1;
		if (p->close)
			lws_callback_on_writable(wsi);
		break;

	default:
		break;
	}

	return lws_callback_http_dummy(wsi, reason, user, in, len);
}

static void
next_leg(lws_sorted_usec_list_t *sul);

static void
leg_quiet(lws_sorted_usec_list_t *sul)
{
	const struct leg *l = &legs[cur];
	int n, answered = 0, failed = 0, fail;

	for (n = 0; n < MAX_REQ; n++) {
		answered += reqs[n].completed;
		failed += reqs[n].failed;
	}

	fail = answered != l->answered || accepted != l->accepted ||
	       failed != (l->refused ? started : 0);

	lwsl_user("leg %d: %s: %s\n", cur, fail ? "FAIL" : "PASS", l->name);
	if (fail) {
		lwsl_err("%s: %d of %d answered, %d failed, %d connections\n",
			 __func__, answered, started, failed, accepted);
		failures++;
	}

	lws_sul_schedule(context, 0, &sul_next, next_leg, 1);
}

static void
start_req(lws_sorted_usec_list_t *sul)
{
	struct lws_client_connect_info i;
	struct req *r = &reqs[started];

	if (started == MAX_REQ || !legs[cur].paths[started])
		return;

	memset(&i, 0, sizeof(i));
	i.context = context;
	i.vhost = vh_cli;
	i.address = server_addr;
	i.host = server_addr;
	i.origin = server_addr;
	/* tcpmux: nobody listens there */
	i.port = legs[cur].refused ? 1 : port;
	i.path = legs[cur].paths[started++];
	i.method = "GET";
	i.protocol = "h1-conns";
	i.opaque_user_data = r;
	i.pwsi = &r->wsi;
	i.ssl_connection = LCCSCF_PIPELINE;

	if (!lws_client_connect_via_info(&i))
		r->failed = 1;
}

static void
start_round(lws_sorted_usec_list_t *sul)
{
	int n;

	for (n = 0; n < ROUND; n++)
		start_req(NULL);
}

static int
callback_cli(struct lws *wsi, enum lws_callback_reasons reason, void *user,
	     void *in, size_t len)
{
	struct req *r = (struct req *)lws_get_opaque_user_data(wsi);
	char rbuf[LWS_PRE + 256], *px = &rbuf[LWS_PRE];
	int lenx = sizeof(rbuf) - LWS_PRE;

	if (!r)
		return lws_callback_http_dummy(wsi, reason, user, in, len);

	switch (reason) {
	case LWS_CALLBACK_RECEIVE_CLIENT_HTTP:
		if (lws_http_client_read(wsi, &px, &lenx) < 0)
			return -1;
		return 0;

	case LWS_CALLBACK_COMPLETED_CLIENT_HTTP:
		r->completed = 1;
		/* the wsi may live on for the connection, but not for r */
		r->wsi = NULL;
		lws_set_opaque_user_data(wsi, NULL);
		if (legs[cur].start == IN_COMPLETED)
			start_req(NULL);
		if (legs[cur].start == AFTER_COMPLETED)
			lws_sul_schedule(context, 0, &sul_start, start_req, 1);
		if (legs[cur].start == IN_ROUNDS && !(++completed % ROUND))
			lws_sul_schedule(context, 0, &sul_start, start_round, 1);
		break;

	case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
	case LWS_CALLBACK_CLOSED_CLIENT_HTTP:
		r->failed = 1;
		r->wsi = NULL;
		lws_set_opaque_user_data(wsi, NULL);
		break;

	default:
		break;
	}

	return lws_callback_http_dummy(wsi, reason, user, in, len);
}

static const struct lws_protocols protocols_srv[] = {
	{ "fake-h1", callback_fx, sizeof(struct fx_pss), 0, 0, NULL, 0 },
	LWS_PROTOCOL_LIST_TERM
};

static const struct lws_protocols protocols_cli[] = {
	{ "h1-conns", callback_cli, 0, 0, 0, NULL, 0 },
	LWS_PROTOCOL_LIST_TERM
};

static void
next_leg(lws_sorted_usec_list_t *sul)
{
	struct lws_context_creation_info info;
	int n;

	/*
	 * Takes what the last leg left open with it, which may tell its
	 * requests so only during this one
	 */
	if (vh_cli) {
		for (n = 0; n < MAX_REQ; n++)
			if (reqs[n].wsi)
				lws_set_opaque_user_data(reqs[n].wsi, NULL);
		lws_vhost_destroy(vh_cli);
	}
	vh_cli = NULL;

	if (++cur == (int)LWS_ARRAY_SIZE(legs)) {
		result = !!failures;
		lws_default_loop_exit(context);
		return;
	}

	memset(reqs, 0, sizeof(reqs));
	accepted = started = completed = 0;

	memset(&info, 0, sizeof(info));
	info.port = CONTEXT_PORT_NO_LISTEN;
	info.vhost_name = "cli";
	info.protocols = protocols_cli;
	info.client_h1_parallel = legs[cur].parallel;
	vh_cli = lws_create_vhost(context, &info);
	if (!vh_cli) {
		lwsl_err("Failed to create client vhost\n");
		lws_default_loop_exit(context);
		return;
	}

	lws_sul_schedule(context, 0, &sul_quiet, leg_quiet,
			 QUIET_MS * LWS_US_PER_MS);

	if (legs[cur].start == IN_ROUNDS) {
		start_round(NULL);
		return;
	}

	do
		start_req(NULL);
	while (legs[cur].start == AT_ONCE && started < MAX_REQ &&
	       legs[cur].paths[started]);
}

static void
sigint_handler(int sig)
{
	lws_default_loop_exit(context);
}

int main(int argc, const char **argv)
{
	struct lws_context_creation_info info;
	const char *p;
	int n = 0;

	lws_context_info_defaults(&info, NULL);
	lws_cmdline_option_handle_builtin(argc, argv, &info);
	/* the defaults budget fds for a lone client; we have both ends */
	info.fd_limit_per_thread = 0;

	if ((p = lws_cmdline_option(argc, argv, "-p")))
		port = atoi(p);

	signal(SIGINT, sigint_handler);

	lwsl_user("LWS API selftest: h1 client connections side by side\n");

	info.options = LWS_SERVER_OPTION_EXPLICIT_VHOSTS;

	context = lws_create_context(&info);
	if (!context) {
		lwsl_err("lws init failed\n");
		return 1;
	}

	info.port = port;
	info.vhost_name = "fx";
	info.protocols = protocols_srv;
	info.options |= LWS_SERVER_OPTION_ADOPT_APPLY_LISTEN_ACCEPT_CONFIG;
	info.listen_accept_role = "raw-skt";
	info.listen_accept_protocol = "fake-h1";

	if (!lws_create_vhost(context, &info)) {
		lwsl_err("Failed to create fixture vhost\n");
		goto bail;
	}

	result = 1;
	lws_sul_schedule(context, 0, &sul_next, next_leg, 1);

	while (n >= 0)
		n = lws_service(context, 0);

bail:
	lws_context_destroy(context);

	lwsl_user("Completed: %s (%d of %d legs failed)\n",
		  result ? "FAIL" : "PASS", failures,
		  (int)LWS_ARRAY_SIZE(legs));

	return result;
}
