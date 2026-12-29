/*
 * lws-api-test-http-server-methods
 *
 * This file is made available under the Creative Commons CC0 1.0
 * Universal Public Domain Dedication.
 *
 * Which methods a server's app gets, over h1 and h2, with
 * .server_any_http_method on the vhost and without, and if
 * lws_http_request_has_body() is right about their bodies.  And that with
 * .no_extended_connect, h2 does not offer the extended CONNECT, nor take it.
 * And that the app gets the uri as it was sent with .server_raw_uri, and every
 * value of a custom header sent several times.  And that with
 * .server_upgrade_optional, a request to upgrade is one like any other if the app
 * doesn't take it.  And that with .server_app_subprotocol, a ws client gets the
 * subprotocol the app chooses, if any, whatever it offers.
 *
 * The app answers with what it was given.  The client is a raw one, that sends
 * the bytes of each request itself.
 */

#include <libwebsockets.h>
#include <string.h>
#include <signal.h>

#define DEADLINE_MS		3000

struct leg {
	const char	*h1;		/* the bytes to send, or NULL: h2 */

	const char	*method;
	const char	*path;		/* NULL: neither :path nor :scheme */
	const char	*protocol;	/* for an extended CONNECT */
	const char	*data;		/* NULL: HEADERS has END_STREAM */

	const char	*expect;	/* has to come from the server */
	const char	*without;	/* and before that, this must not */
	uint8_t		no_ext;		/* .no_extended_connect */
	uint8_t		raw;		/* .server_raw_uri */
	uint8_t		upg;		/* .server_upgrade_optional */
	uint8_t		sub;		/* .server_app_subprotocol */
	uint8_t		ws;		/* the app takes the upgrade */
	const char	*offer;		/* h2: the subprotocols */
	uint8_t		any;
	uint8_t		app;		/* how many requests the app gets */
	uint8_t		split;		/* send it byte by byte */
	uint8_t		custom;		/* h2: send custom headers */
};

#define H1(_m, _r)	_m " /a HTTP/1.1\r\nHost: x\r\n" _r
#define URI(_u)		"GET " _u " HTTP/1.1\r\nHost: x\r\n\r\n"
#define UPG(_m, _p, _r)	H1(_m, "Connection: Upgrade\r\nUpgrade: " _p "\r\n" _r)
#define WS(_r)		UPG("GET", "websocket", "Sec-WebSocket-Version: 13\r\n" \
			    "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" \
			    _r "\r\n")
#define OFFER(_o)	WS("Sec-WebSocket-Protocol: " _o "\r\n")

/* as a subprotocol too long for lws, and two of them are as a list */
#define X16		"xxxxxxxxxxxxxxxx"
#define LONG_NAME	X16 X16 X16 X16 X16

static const struct leg legs[] = {
	/* h1: what lws knows, whatever the case */

	{ .h1 = H1("PATCH", "Content-Length: 4\r\n\r\ndata"),
	  .expect = "PATCH /a body 1 4", .app = 1 },
	{ .h1 = H1("patch", "Content-Length: 4\r\n\r\ndata"),
	  .expect = "PATCH /a body 1 4", .app = 1 },
	{ .h1 = H1("PROPFIND", "\r\n"),		.expect = " 501 " },
	{ .h1 = H1("CONNECT", "\r\n"),		.expect = " 405 " },

	/* h1: any */

	{ .h1 = H1("PATCH", "Content-Length: 4\r\n\r\ndata"),
	  .expect = "PATCH /a body 1 4", .any = 1, .app = 1 },
	{ .h1 = H1("PATCH", "Content-Length: 4\r\n\r\ndata"),
	  .expect = "PATCH /a body 1 4", .any = 1, .app = 1, .split = 1 },
	{ .h1 = H1("patch", "\r\n"),
	  .expect = "patch /a body 0 0", .any = 1, .app = 1 },
	{ .h1 = H1("PROPFIND", "Content-Length: 4\r\n\r\ndata"),
	  .expect = "PROPFIND /a body 1 4", .any = 1, .app = 1 },
	{ .h1 = "\r\n" H1("PROPFIND", "X-Unknown: y\r\nContent-Length: 4\r\n\r\ndata"),
	  .expect = "PROPFIND /a x-unknown:y body 1 4", .any = 1, .app = 1, .split = 1 },
	{ .h1 = H1("PROPFIND", "Transfer-Encoding: chunked\r\n\r\n"
			       "4\r\ndata\r\n0\r\n\r\n"),
	  .expect = "PROPFIND /a body 1 4", .any = 1, .app = 1 },
	/* a method and its uri do not outlive their request */
	{ .h1 = H1("PROPFIND", "\r\n") H1("LOCK", "\r\n") H1("GET", "\r\n"),
	  .expect = "GET /a body 0 0", .any = 1, .app = 3 },
	{ .h1 = "LOCK /a/../b//c?d=e HTTP/1.1\r\nHost: x\r\n\r\n",
	  .expect = "LOCK /b/c [d=e] body 0 0", .any = 1, .app = 1 },
	/* starts like one lws knows, and is the start of one */
	{ .h1 = H1("GETX", "\r\n"),
	  .expect = "GETX /a body 0 0", .any = 1, .app = 1 },
	{ .h1 = H1("PATC", "\r\n"),
	  .expect = "PATC /a body 0 0", .any = 1, .app = 1 },
	{ .h1 = H1("!#$%&'*+-.^_`|~09azAZ", "\r\n"),
	  .expect = "!#$%&'*+-.^_`|~09azAZ /a body 0 0", .any = 1, .app = 1 },
	{ .h1 = H1("a/b", "\r\n"),		.expect = " 400 ", .any = 1 },
	{ .h1 = H1("host:", "\r\n"),		.expect = " 400 ", .any = 1 },
	{ .h1 = H1("", "\r\n"),			.expect = " 400 ", .any = 1 },
	{ .h1 = "PROPFIND\r\n\r\n",		.expect = " 400 ", .any = 1 },
	{ .h1 = "PROPFIND /a\r\n\r\n",		.expect = " 400 ", .any = 1 },
	{ .h1 = H1("CONNECT", "\r\n"),		.expect = " 405 ", .any = 1 },

	/* h2: what lws knows, whatever the case */

	{ .method = "patch", .path = "/a", .data = "data",
	  .expect = "PATCH /a body 1 4", .app = 1 },
	{ .method = "PROPFIND", .path = "/a",
	  .expect = "PROPFIND /a body 0 0", .app = 1 },
	{ .method = "CONNECT",			.expect = "405" },

	/* h2: any */

	{ .method = "patch", .path = "/a", .data = "data",
	  .expect = "patch /a body 1 4", .any = 1, .app = 1 },
	{ .method = "PATCH", .path = "/a", .data = "data",
	  .expect = "PATCH /a body 1 4", .any = 1, .app = 1 },
	{ .method = "POST", .path = "/a", .data = "data",
	  .expect = "POST /a body 1 4", .any = 1, .app = 1 },
	{ .method = "POST", .path = "/a",
	  .expect = "POST /a body 0 0", .any = 1, .app = 1 },
	{ .method = "PROPFIND", .path = "/a", .data = "data",
	  .expect = "PROPFIND /a body 1 4", .any = 1, .app = 1 },
	{ .method = "PROPFIND", .path = "/a",
	  .expect = "PROPFIND /a body 0 0", .any = 1, .app = 1 },
	{ .method = "DELETE", .path = "/a", .data = "data",
	  .expect = "DELETE /a body 1 4", .any = 1, .app = 1 },
	{ .method = "GET", .path = "/a", .data = "data",
	  .expect = "GET /a body 1 4", .any = 1, .app = 1 },
	{ .method = "a/b", .path = "/a",	.expect = "[RST 1]", .any = 1 },
	{ .method = "CONNECT",			.expect = "405", .any = 1 },

	/* h2: the extended CONNECT */

	{ .method = "CONNECT", .path = "/a", .protocol = "websocket",
	  .expect = "[OFFERED 1]" },
	{ .method = "CONNECT", .path = "/a", .protocol = "websocket",
	  .expect = "[RST 1]", .without = "[OFFERED", .no_ext = 1 },
	{ .method = "CONNECT", .path = "/a", .protocol = "foo",
	  .expect = "[RST 1]", .without = "[OFFERED", .no_ext = 1 },
	{ .method = "GET", .path = "/a",
	  .expect = "GET /a body 0 0", .without = "[OFFERED", .no_ext = 1,
	  .app = 1 },

	/* the uri: decoded, with its args split */

	{ .h1 = URI("/a%2fb%23c?x=1%262&y"),
	  .expect = "GET /a/b#c [x=1&2] [y] body 0 0", .app = 1 },
	{ .h1 = URI("/a/../b//c"),
	  .expect = "GET /b/c body 0 0", .app = 1 },
	{ .h1 = URI("/a%zz"),			.expect = " 403 " },
	{ .method = "GET", .path = "/a%2fb%23c?x=1%262&y",
	  .expect = "GET /a/b#c [x=1&2] [y] body 0 0", .app = 1 },

	/* the uri: raw */

	{ .h1 = URI("/a%2fb%23c?x=1%262&y"),
	  .expect = "GET /a%2fb%23c?x=1%262&y body 0 0", .raw = 1, .app = 1 },
	{ .h1 = URI("/a%2fb%23c?x=1%262&y"), .split = 1,
	  .expect = "GET /a%2fb%23c?x=1%262&y body 0 0", .raw = 1, .app = 1 },
	{ .h1 = URI("/a/../b//c/..?d+/../e;?"),
	  .expect = "GET /a/../b//c/..?d+/../e;? body 0 0", .raw = 1, .app = 1 },
	{ .h1 = URI("/a%zz%0a%2"),
	  .expect = "GET /a%zz%0a%2 body 0 0", .raw = 1, .app = 1 },
	{ .h1 = URI("/a\x01"),			.expect = " 403 ", .raw = 1 },
	{ .h1 = URI("?a"),			.expect = " 403 ", .raw = 1 },
	{ .h1 = URI("%2fa"),
	  .expect = "GET %2fa body 0 0", .raw = 1, .app = 1 },
	{ .h1 = URI("*"),			.expect = " 403 " },
	{ .h1 = URI("*"),
	  .expect = "GET * body 0 0", .raw = 1, .app = 1 },
	{ .h1 = URI("http://y/a?b"),		.expect = " 403 " },
	{ .h1 = URI("http://y/a?b"), .split = 1,
	  .expect = "GET http://y/a?b body 0 0", .raw = 1, .app = 1 },
	{ .method = "OPTIONS", .path = "*",	.expect = "403" },
	{ .method = "OPTIONS", .path = "*",
	  .expect = "OPTIONS * body 0 0", .raw = 1, .app = 1 },
	{ .method = "GET", .path = "/a%2fb%23c?x=1%262&y",
	  .expect = "GET /a%2fb%23c?x=1%262&y body 0 0", .raw = 1, .app = 1 },
	{ .method = "GET", .path = "/a%zz%0a%2",
	  .expect = "GET /a%zz%0a%2 body 0 0", .raw = 1, .app = 1 },
	{ .method = "GET", .path = "/a\x01",	.expect = "[GOAWAY 1]", .raw = 1 },

	/* an upgrade the app doesn't take: it says so with its answer, or > 0 */

	{ .h1 = UPG("GET", "websocket", "\r\n"), .expect = " 401 " },
	{ .h1 = UPG("GET", "h2c", "\r\n"),	.expect = " 401 " },
	{ .h1 = UPG("GET", "foo", "\r\n"),	.expect = " 403 " },
	{ .h1 = UPG("POST", "websocket", "Content-Length: 4\r\n\r\ndata"),
	  .expect = " 400 " },
	{ .h1 = UPG("GET", "websocket", "\r\n"),
	  .expect = "GET /a body 0 0", .upg = 1, .app = 1 },
	{ .h1 = UPG("GET", "websocket", "\r\n") H1("OPTIONS", "\r\n"),
	  .expect = "OPTIONS /a body 0 0", .upg = 1, .app = 2 },
	{ .h1 = UPG("GET", "h2c", "HTTP2-Settings: AAMAAABk\r\n\r\n"),
	  .expect = "GET /a body 0 0", .upg = 1, .app = 1 },
	{ .h1 = UPG("OPTIONS", "TLS/1.2, HTTP/1.1", "\r\n"),
	  .expect = "OPTIONS /a body 0 0", .upg = 1, .app = 1 },
	{ .h1 = UPG("POST", "websocket", "Content-Length: 4\r\n\r\ndata"),
	  .expect = "POST /a body 1 4", .upg = 1, .app = 1 },
	{ .h1 = UPG("POST", "foo", "Transfer-Encoding: chunked\r\n\r\n"
				   "4\r\ndata\r\n0\r\n\r\n"),
	  .expect = "POST /a body 1 4", .upg = 1, .app = 1, .split = 1 },

	/* ws subprotocols: lws chooses by the names of the vhost's protocols */

	{ .h1 = WS(""), .ws = 1,
	  .expect = "ws open", .without = "-WebSocket-Protocol", .app = 1 },
	{ .h1 = OFFER("x, app"), .ws = 1,
	  .expect = "Sec-WebSocket-Protocol: app\r\n", .app = 1 },
	{ .h1 = OFFER("x"), .ws = 1,		.expect = " 400 " },
	{ .h1 = OFFER(LONG_NAME), .ws = 1,	.expect = " 400 " },
	{ .h1 = OFFER(LONG_NAME ", " LONG_NAME), .ws = 1, .expect = " 400 " },
	{ .method = "CONNECT", .path = "/a", .protocol = "websocket",
	  .offer = "app", .ws = 1,		.expect = "ws open", .app = 1 },
	{ .method = "CONNECT", .path = "/a", .protocol = "websocket",
	  .offer = "x", .ws = 1,		.expect = "400" },

	/* ... or the app does, here the "x-choose" of the request */

	{ .h1 = WS(""), .ws = 1, .sub = 1,
	  .expect = "ws open", .without = "-WebSocket-Protocol", .app = 1 },
	{ .h1 = OFFER("x, app"), .ws = 1, .sub = 1,
	  .expect = "ws open", .without = "-WebSocket-Protocol", .app = 1 },
	{ .h1 = OFFER(LONG_NAME ", " LONG_NAME), .ws = 1, .sub = 1,
	  .expect = "ws open", .without = "-WebSocket-Protocol", .app = 1 },
	{ .h1 = WS("Sec-WebSocket-Protocol: x, app, y\r\nx-choose: y\r\n"),
	  .ws = 1, .sub = 1,			.app = 1,
	  .expect = "sec-websocket-protocol: y\r\n",
	  .without = "Sec-WebSocket-Protocol" },
	{ .method = "CONNECT", .path = "/a", .protocol = "websocket",
	  .offer = "x", .ws = 1, .sub = 1,	.expect = "ws open", .app = 1 },
	{ .method = "CONNECT", .path = "/a", .protocol = "websocket",
	  .offer = LONG_NAME, .ws = 1, .sub = 1, .expect = "ws open", .app = 1 },

	/* custom headers: one that repeats, around another */

	{ .h1 = H1("GET", "x-a: 1\r\nx-b: 22\r\nX-A: 333\r\n\r\n"),
	  .expect = "GET /a x-a:1 x-b:22 x-a:333 first 1 body 0 0", .app = 1 },
	{ .method = "GET", .path = "/a", .custom = 1,
	  .expect = "GET /a x-a:1 x-b:22 x-a:333 first 1 body 0 0", .app = 1 },
};

struct app_pss {
	char		text[128];
	size_t		rx;
	uint8_t		has_body;
};

static struct lws_context *context;
static lws_sorted_usec_list_t sul_next, sul_deadline;
static int result, cur = -1, failures, port = 7681;
static const char *server_addr = "127.0.0.1";
static struct lws *cwsi;

/* the leg's bytes, and what came of them */
static uint8_t tx[LWS_PRE + 1024], rx[8192];
static size_t tx_len, tx_pos, rx_len;
static unsigned int heard;

static void
next_leg(lws_sorted_usec_list_t *sul);

struct custom {
	struct lws	*wsi;
	char		*p, *end;
};

static void
custom_cb(const char *name, int nlen, void *opaque)
{
	struct custom *c = (struct custom *)opaque;
	char value[16];
	int n = lws_hdr_custom_length(c->wsi, name, nlen);

	if (n != lws_hdr_custom_copy(c->wsi, value, sizeof(value), name, nlen))
		n = -1;

	c->p += lws_snprintf(c->p, lws_ptr_diff_size_t(c->end, c->p),
			     " %.*s%s", nlen, name, n < 0 ? "?" : value);
}

static int
callback_app(struct lws *wsi, enum lws_callback_reasons reason, void *user,
	     void *in, size_t len)
{
	static const char * const names[] = { "GET", "POST", "OPTIONS", "PUT",
				"PATCH", "DELETE", "CONNECT", "HEAD" };
	uint8_t buf[LWS_PRE + 1024], *start = &buf[LWS_PRE], *p = start,
		*end = &buf[sizeof(buf) - 1];
	struct app_pss *pss = (struct app_pss *)user;
	struct custom c;
	char name[64], *uri;
	int n, uri_len;

	switch (reason) {
	case LWS_CALLBACK_HTTP_CONFIRM_UPGRADE:
		if (legs[cur].ws)
			return 0;
		if (!legs[cur].upg)
			lws_return_http_status(wsi, HTTP_STATUS_UNAUTHORIZED,
					       NULL);
		return 1;

	case LWS_CALLBACK_ADD_HEADERS:
	{
		struct lws_process_html_args *args =
					(struct lws_process_html_args *)in;

		if (!legs[cur].ws ||
		    lws_hdr_custom_copy(wsi, name, sizeof(name), "x-choose:",
					9) < 0)
			break;
		return lws_add_http_header_by_name(wsi,
				(const uint8_t *)"sec-websocket-protocol:",
				(const uint8_t *)name, (int)strlen(name),
				(uint8_t **)&args->p,
				(uint8_t *)args->p + args->max_len);
	}

	case LWS_CALLBACK_ESTABLISHED:
		heard++;
		lws_callback_on_writable(wsi);
		return 0;

	case LWS_CALLBACK_SERVER_WRITEABLE:
		memcpy(p, "ws open", 7);
		return lws_write(wsi, p, 7, LWS_WRITE_TEXT) != 7;

	case LWS_CALLBACK_HTTP:
		heard++;
		n = lws_http_get_uri_and_method(wsi, &uri, &uri_len);
		if (n < 0)
			return -1;
		if (n == LWSHUMETH_COLON_PATH) {
			if (lws_hdr_copy(wsi, name, sizeof(name),
					 WSI_TOKEN_HTTP_COLON_METHOD) <= 0)
				return -1;
		} else
			lws_strncpy(name, names[n], sizeof(name));
		c.wsi = wsi;
		c.p = pss->text;
		c.end = pss->text + sizeof(pss->text);
		c.p += lws_snprintf(c.p, sizeof(pss->text), "%s %.*s", name,
				    uri_len, uri);
		for (n = 0; lws_hdr_copy_fragment(wsi, name, sizeof(name),
					WSI_TOKEN_HTTP_URI_ARGS, n) >= 0; n++)
			c.p += lws_snprintf(c.p, lws_ptr_diff_size_t(c.end, c.p),
					    " [%s]", name);
		lws_hdr_custom_name_foreach(wsi, custom_cb, &c);
		/* asked for by name, it's the first */
		if (lws_hdr_custom_copy(wsi, name, sizeof(name), "x-a:", 4) >= 0)
			lws_snprintf(c.p, lws_ptr_diff_size_t(c.end, c.p),
				     " first %s", name);
		pss->rx = 0;
		pss->has_body = !!lws_http_request_has_body(wsi);
		if (!pss->has_body)
			lws_callback_on_writable(wsi);
		return 0;

	case LWS_CALLBACK_HTTP_BODY:
		pss->rx += len;
		return 0;

	case LWS_CALLBACK_HTTP_BODY_COMPLETION:
		if (pss->has_body)
			lws_callback_on_writable(wsi);
		return 0;

	case LWS_CALLBACK_HTTP_WRITEABLE:
		if (!pss || !pss->text[0])
			break;
		n = lws_snprintf(name, sizeof(name), " body %d %d",
				 pss->has_body, (int)pss->rx);
		n += (int)strlen(pss->text);
		if (lws_add_http_common_headers(wsi, HTTP_STATUS_OK,
						"text/plain", (unsigned int)n,
						&p, end) ||
		    lws_finalize_write_http_header(wsi, start, &p, end))
			return 1;
		n = lws_snprintf((char *)start, lws_ptr_diff_size_t(end, start),
				 "%s%s", pss->text, name);
		pss->text[0] = '\0';
		if (lws_write(wsi, start, (size_t)n, LWS_WRITE_HTTP_FINAL) != n)
			return 1;
		if (lws_http_transaction_completed(wsi))
			return -1;
		return 0;

	default:
		break;
	}

	return lws_callback_http_dummy(wsi, reason, user, in, len);
}

/* one h2 frame on stream 1, or on the connection for SETTINGS */
static void
h2_frame(uint8_t type, uint8_t flags, const uint8_t *pay, size_t len)
{
	uint8_t *p = &tx[LWS_PRE + tx_len];

	*p++ = 0;
	*p++ = (uint8_t)(len >> 8);
	*p++ = (uint8_t)len;
	*p++ = type;
	*p++ = flags;
	*p++ = 0;
	*p++ = 0;
	*p++ = 0;
	*p++ = type == 4 ? 0 : 1;
	if (len)
		memcpy(p, pay, len);
	tx_len += 9 + len;
}

/* a literal header field without indexing, its name from the static table */
static size_t
hpack_literal(uint8_t *p, uint8_t name, const char *value)
{
	size_t len = strlen(value);

	p[0] = name;
	p[1] = (uint8_t)len;
	memcpy(p + 2, value, len);

	return len + 2;
}

/* the same, with a literal name */
static size_t
hpack_custom(uint8_t *p, const char *name, const char *value)
{
	size_t len = strlen(name);

	p[0] = 0;
	p[1] = (uint8_t)len;
	memcpy(p + 2, name, len);

	/* leaves the name's last byte as it is */
	return len + 1 + hpack_literal(p + len + 1, p[len + 1], value);
}

static void
compose(const struct leg *l)
{
	static const char * const preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
	uint8_t block[256];
	size_t n = 0;

	tx_len = strlen(l->h1 ? l->h1 : preface);
	memcpy(&tx[LWS_PRE], l->h1 ? l->h1 : preface, tx_len);
	if (l->h1)
		return;

	h2_frame(4 /* SETTINGS */, 0, NULL, 0);
	n += hpack_literal(block + n, 2 /* :method */, l->method);
	if (l->path) {
		block[n++] = 0x86; /* :scheme http */
		n += hpack_literal(block + n, 4 /* :path */, l->path);
	}
	if (l->protocol)
		n += hpack_custom(block + n, ":protocol", l->protocol);
	n += hpack_literal(block + n, 1 /* :authority */, "x");
	if (l->offer) {
		n += hpack_custom(block + n, "sec-websocket-version", "13");
		n += hpack_custom(block + n, "sec-websocket-protocol", l->offer);
	}
	if (l->custom) {
		n += hpack_custom(block + n, "x-a", "1");
		n += hpack_custom(block + n, "x-b", "22");
		n += hpack_custom(block + n, "x-a", "333");
	}
	h2_frame(1 /* HEADERS */,
		 (uint8_t)(4 /* END_HEADERS */ |
			   (l->path && !l->data && !l->protocol)),
		 block, n);
	if (l->data)
		h2_frame(0 /* DATA */, 1 /* END_STREAM */,
			 (const uint8_t *)l->data, strlen(l->data));
}

/*
 * Is it in what came?  For h2, the DATA counts, how the stream ended, and the
 * SETTINGS' offer of the extended CONNECT.
 */
static int
came(const struct leg *l, const char *what)
{
	char text[sizeof(rx) + 1], *t = text;
	size_t pos = 0, n, m;

	if (l->h1) {
		memcpy(text, rx, rx_len);
		text[rx_len] = '\0';

		return !!strstr(text, what);
	}

	*t = '\0';
	while (rx_len - pos >= 9) {
		n = ((size_t)rx[pos + 1] << 8) | rx[pos + 2];
		if (rx_len - pos < 9 + n)
			break;
		if (rx[pos + 3] == 0) {
			memcpy(t, &rx[pos + 9], n);
			t += n;
			*t = '\0';
		}
		if (rx[pos + 3] == 4)
			for (m = pos + 9; m + 6 <= pos + 9 + n; m += 6)
				if (rx[m + 1] == 8)
					t += lws_snprintf(t, 16, "[OFFERED %u]",
							  rx[m + 5]);
		/* the last byte of the error code, a GOAWAY's is behind an id */
		if (rx[pos + 3] == 3 || rx[pos + 3] == 7)
			t += lws_snprintf(t, 16, "[%s %u]",
					  rx[pos + 3] == 3 ? "RST" : "GOAWAY",
					  rx[pos + 9 + (rx[pos + 3] == 3 ? 3 : 7)]);
		pos += 9 + n;
	}

	return !!strstr(text, what);
}

static void
leg_done(int fail)
{
	const struct leg *l = &legs[cur];

	lwsl_user("leg %d: %s: %s, any %d\n", cur, fail ? "FAIL" : "PASS",
		  l->h1 ? "h1" : "h2", l->any);
	if (fail) {
		lwsl_err("%s: want '%s' without '%s' and the app hearing %d, "
			 "it did %u\n", __func__, l->expect,
			 l->without ? l->without : "", l->app, heard);
		lwsl_hexdump_err(rx, rx_len);
		failures++;
	}

	lws_sul_cancel(&sul_deadline);
	lws_sul_schedule(context, 0, &sul_next, next_leg, 1);
}

static void
deadline(lws_sorted_usec_list_t *sul)
{
	leg_done(1);
}

static int
callback_cli(struct lws *wsi, enum lws_callback_reasons reason, void *user,
	     void *in, size_t len)
{
	const struct leg *l = &legs[cur];
	size_t n;

	if (wsi != cwsi && reason != LWS_CALLBACK_RAW_CONNECTED)
		/* of a leg that is over */
		return lws_callback_http_dummy(wsi, reason, user, in, len);

	switch (reason) {
	case LWS_CALLBACK_RAW_CONNECTED:
		cwsi = wsi;
		lws_callback_on_writable(wsi);
		break;

	case LWS_CALLBACK_RAW_WRITEABLE:
		n = l->split && tx_pos < tx_len ? 1 : tx_len - tx_pos;
		if (!n)
			break;
		/* what is before the byte went already, it may be written on */
		if (lws_write(wsi, &tx[LWS_PRE + tx_pos], n,
			      LWS_WRITE_RAW) != (int)n)
			return -1;
		tx_pos += n;
		if (tx_pos < tx_len)
			lws_callback_on_writable(wsi);
		break;

	case LWS_CALLBACK_RAW_RX:
		if (rx_len + len > sizeof(rx))
			return -1;
		memcpy(rx + rx_len, in, len);
		rx_len += len;
		if (!came(l, l->expect))
			break;
		cwsi = NULL;
		leg_done(heard != l->app || (l->without && came(l, l->without)));
		return -1;

	default:
		break;
	}

	return lws_callback_http_dummy(wsi, reason, user, in, len);
}

static const struct lws_protocols protocols_srv[] = {
	{ "app", callback_app, sizeof(struct app_pss), 0, 0, NULL, 0 },
	LWS_PROTOCOL_LIST_TERM
};

static const struct lws_protocols protocols_cli[] = {
	{ "peer", callback_cli, 0, 0, 0, NULL, 0 },
	LWS_PROTOCOL_LIST_TERM
};

static void
next_leg(lws_sorted_usec_list_t *sul)
{
	struct lws_client_connect_info i;

	if (++cur == (int)LWS_ARRAY_SIZE(legs)) {
		result = !!failures;
		lws_default_loop_exit(context);
		return;
	}

	compose(&legs[cur]);
	tx_pos = rx_len = 0;
	heard = 0;
	cwsi = NULL;

	lws_sul_schedule(context, 0, &sul_deadline, deadline,
			 DEADLINE_MS * LWS_US_PER_MS);

	memset(&i, 0, sizeof(i));
	i.context = context;
	i.vhost = lws_get_vhost_by_name(context, "cli");
	i.address = server_addr;
	i.host = server_addr;
	i.port = port + (legs[cur].h1 ? 0 : 2) + legs[cur].any +
		 (legs[cur].no_ext ? 2 : 0) +
		 (legs[cur].raw ? (legs[cur].h1 ? 5 : 4) : 0) +
		 (legs[cur].upg ? 7 : 0) +
		 (legs[cur].sub ? (legs[cur].h1 ? 8 : 7) : 0);
	i.method = "RAW";
	i.local_protocol_name = "peer";

	if (!lws_client_connect_via_info(&i))
		leg_done(1);
}

static const struct lws_http_mount mount = {
	.mountpoint		= "/",
	.mountpoint_len		= 1,
	.origin			= "app",
	.origin_protocol	= LWSMPRO_CALLBACK,
	.protocol		= "app",
};

static void
sigint_handler(int sig)
{
	lws_default_loop_exit(context);
}

int main(int argc, const char **argv)
{
	static const char * const names[] = { "h1", "h1-any", "h2", "h2-any",
						"h2-no-ext", "h1-raw", "h2-raw",
						"h1-upg", "h1-sub", "h2-sub" };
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

	lwsl_user("LWS API selftest: http server methods\n");

	info.options = LWS_SERVER_OPTION_EXPLICIT_VHOSTS;

	context = lws_create_context(&info);
	if (!context) {
		lwsl_err("lws init failed\n");
		return 1;
	}

	info.port = CONTEXT_PORT_NO_LISTEN;
	info.vhost_name = "cli";
	info.protocols = protocols_cli;
	if (!lws_create_vhost(context, &info)) {
		lwsl_err("Failed to create client vhost\n");
		goto bail;
	}

	info.protocols = protocols_srv;
	for (n = 0; n < (int)LWS_ARRAY_SIZE(names); n++) {
		info.port = port + n;
		info.vhost_name = names[n];
		info.server_any_http_method = n == 1 || n == 3;
		info.no_extended_connect = n == 4;
		info.server_raw_uri = n == 5 || n == 6;
		info.server_upgrade_optional = n == 7;
		info.server_app_subprotocol = n >= 8;
		info.options = LWS_SERVER_OPTION_EXPLICIT_VHOSTS;
		if (n >= 2 && n != 5 && n != 7 && n != 8)
			info.options |= LWS_SERVER_OPTION_H2_PRIOR_KNOWLEDGE;
		if (!lws_create_vhost(context, &info)) {
			lwsl_err("Failed to create server vhost\n");
			goto bail;
		}
	}

	/* a mount would be matched with the undecoded path */
	info.port = CONTEXT_PORT_NO_LISTEN_SERVER;
	info.vhost_name = "raw-mount";
	info.server_raw_uri = 1;
	info.mounts = &mount;
	if (lws_create_vhost(context, &info)) {
		lwsl_err("a vhost got both mounts and raw uris\n");
		failures++;
	}

	result = 1;
	lws_sul_schedule(context, 0, &sul_next, next_leg, 1);

	n = 0;
	while (n >= 0)
		n = lws_service(context, 0);

bail:
	lws_context_destroy(context);

	lwsl_user("Completed: %s (%d of %d legs failed)\n",
		  result ? "FAIL" : "PASS", failures,
		  (int)LWS_ARRAY_SIZE(legs));

	return result;
}
