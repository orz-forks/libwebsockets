/*
 * lws-api-test-h1-client-methods
 *
 * This file is made available under the Creative Commons CC0 1.0
 * Universal Public Domain Dedication.
 *
 * What a client connection's .method gets.  By default lws knows a few http
 * methods, and "RAW" and others mean a connection that is not http.  With
 * .client_any_http_method on the vhost each is sent as an http request's, those
 * included, and what can't be a method is refused.
 *
 * The "server" is a raw tcp fixture that keeps the first line it is sent, and
 * answers with a 200.  A raw client connection is told by the callback it gets.
 */

#include <libwebsockets.h>
#include <string.h>
#include <signal.h>

#define QUIET_MS		200

enum {
	SENT,		/* the method starts the request line */
	RAW_CONN,	/* a raw connection, that sends nothing */
	REFUSED		/* the connect call fails */
};

struct leg {
	const char	*method;
	uint8_t		any;
	uint8_t		expect;
};

static const struct leg legs[] = {
	{ "GET",			0, SENT },
	{ "PATCH",			0, SENT },
	{ "RAW",			0, RAW_CONN },

	{ "GET",			1, SENT },
	{ "PROPFIND",			1, SENT },
	{ "patch",			1, SENT },
	{ "!#$%&'*+-.^_`|~09azAZ",	1, SENT },
	{ "RAW",			1, SENT },
	{ "UDP",			1, SENT },
	{ "MQTT",			1, SENT },
	{ "QUIC",			1, SENT },

	{ "",				1, REFUSED },
	{ " GET",			1, REFUSED },
	{ "GET / HTTP/1.1\r\nx:",	1, REFUSED },
	{ "a/b",			1, REFUSED },
	{ "\xc3\xa9",			1, REFUSED },
};

struct fx_pss {
	char		rx[2048];
	size_t		rxlen;
	uint8_t		tx;
};

static struct lws_context *context;
static struct lws_vhost *vh_cli;
static lws_sorted_usec_list_t sul_next, sul_quiet;
static int result, cur = -1, failures, port = 7681;
static const char *server_addr = "127.0.0.1";

/* what the leg saw */
static char line[128];
static uint8_t completed, raw_conn, refused;

static const char * const resp =
	"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";

static int
callback_fx(struct lws *wsi, enum lws_callback_reasons reason, void *user,
	    void *in, size_t len)
{
	struct fx_pss *p = (struct fx_pss *)user;
	uint8_t buf[LWS_PRE + 256];
	size_t n;

	switch (reason) {
	case LWS_CALLBACK_RAW_RX:
		if (p->rxlen + len >= sizeof(p->rx)) {
			lwsl_err("%s: fixture rx overflow\n", __func__);
			return -1;
		}
		memcpy(p->rx + p->rxlen, in, len);
		p->rxlen += len;
		p->rx[p->rxlen] = '\0';

		if (!strstr(p->rx, "\r\n\r\n"))
			break;

		lws_strnncpy(line, p->rx, strcspn(p->rx, "\r"), sizeof(line));
		p->tx = 1;
		lws_callback_on_writable(wsi);
		break;

	case LWS_CALLBACK_RAW_WRITEABLE:
		if (!p->tx)
			break;
		p->tx = 0;
		n = strlen(resp);
		memcpy(buf + LWS_PRE, resp, n);
		if (lws_write(wsi, buf + LWS_PRE, n, LWS_WRITE_RAW) != (int)n)
			return -1;
		break;

	default:
		break;
	}

	return lws_callback_http_dummy(wsi, reason, user, in, len);
}

static int
callback_cli(struct lws *wsi, enum lws_callback_reasons reason, void *user,
	     void *in, size_t len)
{
	switch (reason) {
	case LWS_CALLBACK_RAW_CONNECTED:
		raw_conn = 1;
		break;

	case LWS_CALLBACK_COMPLETED_CLIENT_HTTP:
		completed = 1;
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
	{ "h1-methods", callback_cli, 0, 0, 0, NULL, 0 },
	LWS_PROTOCOL_LIST_TERM
};

static void
next_leg(lws_sorted_usec_list_t *sul);

static void
leg_quiet(lws_sorted_usec_list_t *sul)
{
	const struct leg *l = &legs[cur];
	char want[128];
	int fail;

	want[0] = '\0';
	if (l->expect == SENT)
		lws_snprintf(want, sizeof(want), "%s /x HTTP/1.1", l->method);

	fail = strcmp(line, want) || completed != (l->expect == SENT) ||
	       raw_conn != (l->expect == RAW_CONN) ||
	       refused != (l->expect == REFUSED);

	lwsl_user("leg %d: %s: any %d\n", cur, fail ? "FAIL" : "PASS", l->any);
	if (fail) {
		lwsl_err("%s: '%s': got line '%s', completed %d, raw %d, "
			 "refused %d\n", __func__, l->method, line, completed,
			 raw_conn, refused);
		failures++;
	}

	lws_sul_schedule(context, 0, &sul_next, next_leg, 1);
}

static void
next_leg(lws_sorted_usec_list_t *sul)
{
	struct lws_context_creation_info info;
	struct lws_client_connect_info i;

	if (vh_cli)
		lws_vhost_destroy(vh_cli);
	vh_cli = NULL;

	if (++cur == (int)LWS_ARRAY_SIZE(legs)) {
		result = !!failures;
		lws_default_loop_exit(context);
		return;
	}

	line[0] = '\0';
	completed = raw_conn = refused = 0;

	memset(&info, 0, sizeof(info));
	info.port = CONTEXT_PORT_NO_LISTEN;
	info.vhost_name = "cli";
	info.protocols = protocols_cli;
	info.client_any_http_method = legs[cur].any;
	vh_cli = lws_create_vhost(context, &info);
	if (!vh_cli) {
		lwsl_err("Failed to create client vhost\n");
		lws_default_loop_exit(context);
		return;
	}

	lws_sul_schedule(context, 0, &sul_quiet, leg_quiet,
			 QUIET_MS * LWS_US_PER_MS);

	memset(&i, 0, sizeof(i));
	i.context = context;
	i.vhost = vh_cli;
	i.address = server_addr;
	i.host = server_addr;
	i.port = port;
	i.path = "/x";
	i.method = legs[cur].method;
	i.protocol = "h1-methods";

	if (!lws_client_connect_via_info(&i))
		refused = 1;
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

	lwsl_user("LWS API selftest: h1 client methods\n");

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
