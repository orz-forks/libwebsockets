/*
 * lws-api-test-client-proxy-timeout
 *
 * This file is made available under the Creative Commons CC0 1.0
 * Universal Public Domain Dedication.
 *
 * How long an http proxy has to answer our CONNECT: .timeout_secs by default,
 * or .http_proxy_timeout_secs, which may be longer.  A proxy that takes no more
 * than that is waited for.  Requests that are queued on the one that connects are
 * given up with it, for the same reason.
 *
 * The "proxy" is a raw tcp fixture that goes by the host it is asked for:
 *
 *  - silent: it never answers
 *  - late:   it does after LATE_SECS, and then plays the server as well
 *  - ::1:    it does at once, and plays the server, if both the request line and
 *            Host: have the address in brackets, as in RFC 9110 9.3.6.  It is
 *            silent if not.
 *
 * All legs run at the same time, each on a client vhost of its own.
 */

#include <libwebsockets.h>
#include <string.h>
#include <signal.h>

#define TIMEOUT_SECS		1
#define LATE_SECS		2
#define PROXY_TIMEOUT_SECS	3
#define SLACK_MS		900

#define CONNECT_V6		"CONNECT [::1]:80 HTTP/1.1\r\n" \
				"Host: [::1]:80\r\n"

struct leg {
	const char	*name;
	const char	*host;
	unsigned int	proxy_timeout_secs;
	unsigned int	ends_secs;
	uint8_t		answered;
	uint8_t		queued;	/* requests on top of the first one */
};

static const struct leg legs[] = {
	{ "by default a silent proxy has .timeout_secs",
	  "silent", 0, TIMEOUT_SECS, 0, 0 },
	{ "a silent proxy has .http_proxy_timeout_secs",
	  "silent", PROXY_TIMEOUT_SECS, PROXY_TIMEOUT_SECS, 0, 0 },
	{ "those queued on a silent proxy have no more than that",
	  "silent", PROXY_TIMEOUT_SECS, PROXY_TIMEOUT_SECS, 0, 3 },
	{ "a late proxy is waited for",
	  "late", PROXY_TIMEOUT_SECS, LATE_SECS, 1, 0 },
	{ "a proxy is asked for an IPv6 address in brackets",
	  "::1", PROXY_TIMEOUT_SECS, 0, 1, 0 },
};

struct fx_pss {
	const char	*tx;
};

static struct lws_context *context;
static int result = 1, failures, ended, port = 7681;
static uint8_t leg_ended[LWS_ARRAY_SIZE(legs)];
static lws_usec_t us_start;

static int
callback_fx(struct lws *wsi, enum lws_callback_reasons reason, void *user,
	    void *in, size_t len)
{
	struct fx_pss *p = (struct fx_pss *)user;
	uint8_t buf[LWS_PRE + 128];
	size_t n;

	switch (reason) {
	case LWS_CALLBACK_RAW_RX:
		if (len > 13 && !strncmp((const char *)in, "CONNECT late:", 13)) {
			p->tx = "HTTP/1.1 200 OK\r\n\r\n";
			lws_set_timer_usecs(wsi, LATE_SECS * LWS_US_PER_SEC);
		}
		if (len > strlen(CONNECT_V6) &&
		    !strncmp((const char *)in, CONNECT_V6, strlen(CONNECT_V6))) {
			p->tx = "HTTP/1.1 200 OK\r\n\r\n";
			lws_callback_on_writable(wsi);
		}
		if (len > 4 && !strncmp((const char *)in, "GET ", 4)) {
			p->tx = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
			lws_callback_on_writable(wsi);
		}
		return 0;

	case LWS_CALLBACK_TIMER:
		lws_callback_on_writable(wsi);
		return 0;

	case LWS_CALLBACK_RAW_WRITEABLE:
		if (!p->tx)
			return 0;
		n = strlen(p->tx);
		memcpy(buf + LWS_PRE, p->tx, n);
		p->tx = NULL;
		if (lws_write(wsi, buf + LWS_PRE, n, LWS_WRITE_RAW) != (int)n)
			return -1;
		return 0;

	default:
		break;
	}

	return lws_callback_http_dummy(wsi, reason, user, in, len);
}

static void
leg_end(const struct leg *l, int answered, const char *why)
{
	int ms = (int)((lws_now_usecs() - us_start) / LWS_US_PER_MS),
	    due = (int)l->ends_secs * 1000, idx = (int)(l - legs), fail;

	if (leg_ended[idx] > l->queued)
		return;
	leg_ended[idx]++;

	fail = answered != l->answered || ms < due || ms > due + SLACK_MS ||
	       (!answered && strncmp(why, "Timed out waiting for proxy ", 28));

	lwsl_user("leg %d: %s: %s\n", idx, fail ? "FAIL" : "PASS", l->name);
	if (fail) {
		lwsl_err("%s: %s after %dms, due at %dms\n", __func__,
			 answered ? "answered" : why, ms, due);
		failures++;
	}

	if (leg_ended[idx] > l->queued &&
	    ++ended == (int)LWS_ARRAY_SIZE(legs)) {
		result = !!failures;
		lws_default_loop_exit(context);
	}
}

static int
callback_cli(struct lws *wsi, enum lws_callback_reasons reason, void *user,
	     void *in, size_t len)
{
	const struct leg *l = (const struct leg *)lws_get_opaque_user_data(wsi);

	if (l)
		switch (reason) {
		case LWS_CALLBACK_COMPLETED_CLIENT_HTTP:
			leg_end(l, 1, NULL);
			break;
		case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
			leg_end(l, 0, in ? (const char *)in : "(no reason)");
			break;
		case LWS_CALLBACK_CLOSED_CLIENT_HTTP:
			leg_end(l, 0, "closed");
			break;
		default:
			break;
		}

	return lws_callback_http_dummy(wsi, reason, user, in, len);
}

static const struct lws_protocols protocols_fx[] = {
	{ "fake-proxy", callback_fx, sizeof(struct fx_pss), 0, 0, NULL, 0 },
	LWS_PROTOCOL_LIST_TERM
};

static const struct lws_protocols protocols_cli[] = {
	{ "proxy-timeout", callback_cli, 0, 0, 0, NULL, 0 },
	LWS_PROTOCOL_LIST_TERM
};

static int
start_leg(const struct leg *l)
{
	struct lws_context_creation_info info;
	struct lws_client_connect_info i;
	int n;

	memset(&info, 0, sizeof(info));
	info.port = CONTEXT_PORT_NO_LISTEN;
	info.vhost_name = l->name;
	info.protocols = protocols_cli;
	info.http_proxy_address = "127.0.0.1";
	info.http_proxy_port = (unsigned int)port;
	info.http_proxy_timeout_secs = l->proxy_timeout_secs;

	memset(&i, 0, sizeof(i));
	i.context = context;
	i.vhost = lws_create_vhost(context, &info);
	if (!i.vhost) {
		lwsl_err("Failed to create client vhost\n");
		return 1;
	}
	i.address = l->host;
	i.host = l->host;
	i.origin = l->host;
	i.port = 80;
	i.path = "/";
	i.method = "GET";
	i.protocol = protocols_cli[0].name;
	i.opaque_user_data = (void *)l;
	if (l->queued)
		i.ssl_connection = LCCSCF_PIPELINE;

	for (n = 0; n <= l->queued; n++)
		if (!lws_client_connect_via_info(&i))
			return 1;

	return 0;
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
	size_t m;
	int n = 0;

	lws_context_info_defaults(&info, NULL);
	lws_cmdline_option_handle_builtin(argc, argv, &info);
	/* the defaults budget fds for a lone client; we have both ends */
	info.fd_limit_per_thread = 0;
	info.timeout_secs = TIMEOUT_SECS;

	if ((p = lws_cmdline_option(argc, argv, "-p")))
		port = atoi(p);

	signal(SIGINT, sigint_handler);

	lwsl_user("LWS API selftest: how long an http proxy may take\n");

	info.options = LWS_SERVER_OPTION_EXPLICIT_VHOSTS;

	context = lws_create_context(&info);
	if (!context) {
		lwsl_err("lws init failed\n");
		return 1;
	}

	info.port = port;
	info.vhost_name = "fx";
	info.protocols = protocols_fx;
	info.options |= LWS_SERVER_OPTION_ADOPT_APPLY_LISTEN_ACCEPT_CONFIG;
	info.listen_accept_role = "raw-skt";
	info.listen_accept_protocol = "fake-proxy";

	if (!lws_create_vhost(context, &info)) {
		lwsl_err("Failed to create fixture vhost\n");
		goto bail;
	}

	us_start = lws_now_usecs();
	for (m = 0; m < LWS_ARRAY_SIZE(legs); m++)
		if (start_leg(&legs[m])) {
			lwsl_err("Failed to start leg %d\n", (int)m);
			goto bail;
		}

	while (n >= 0)
		n = lws_service(context, 0);

bail:
	lws_context_destroy(context);

	lwsl_user("Completed: %s (%d of %d legs failed)\n",
		  result ? "FAIL" : "PASS", failures,
		  (int)LWS_ARRAY_SIZE(legs));

	return result;
}
