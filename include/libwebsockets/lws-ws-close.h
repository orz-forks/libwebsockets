/*
 * libwebsockets - small server side websockets and web server implementation
 *
 * Copyright (C) 2010 - 2019 Andy Green <andy@warmcat.com>
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 */

/*! \defgroup wsclose Websocket Close
 *
 * ##Websocket close frame control
 *
 * When we close a ws connection, we can send a reason code and a short
 * UTF-8 description back with the close packet.
 */
///@{

/*
 * NOTE: These public enums are part of the abi.  If you want to add one,
 * add it at where specified so existing users are unaffected.
 */
/** enum lws_close_status - RFC6455 close status codes */
enum lws_close_status {
	LWS_CLOSE_STATUS_NOSTATUS				=    0,
	LWS_CLOSE_STATUS_NORMAL					= 1000,
	/**< 1000 indicates a normal closure, meaning that the purpose for
      which the connection was established has been fulfilled. */
	LWS_CLOSE_STATUS_GOINGAWAY				= 1001,
	/**< 1001 indicates that an endpoint is "going away", such as a server
      going down or a browser having navigated away from a page. */
	LWS_CLOSE_STATUS_PROTOCOL_ERR				= 1002,
	/**< 1002 indicates that an endpoint is terminating the connection due
      to a protocol error. */
	LWS_CLOSE_STATUS_UNACCEPTABLE_OPCODE			= 1003,
	/**< 1003 indicates that an endpoint is terminating the connection
      because it has received a type of data it cannot accept (e.g., an
      endpoint that understands only text data MAY send this if it
      receives a binary message). */
	LWS_CLOSE_STATUS_RESERVED				= 1004,
	/**< Reserved.  The specific meaning might be defined in the future. */
	LWS_CLOSE_STATUS_NO_STATUS				= 1005,
	/**< 1005 is a reserved value and MUST NOT be set as a status code in a
      Close control frame by an endpoint.  It is designated for use in
      applications expecting a status code to indicate that no status
      code was actually present. */
	LWS_CLOSE_STATUS_ABNORMAL_CLOSE				= 1006,
	/**< 1006 is a reserved value and MUST NOT be set as a status code in a
      Close control frame by an endpoint.  It is designated for use in
      applications expecting a status code to indicate that the
      connection was closed abnormally, e.g., without sending or
      receiving a Close control frame. */
	LWS_CLOSE_STATUS_INVALID_PAYLOAD			= 1007,
	/**< 1007 indicates that an endpoint is terminating the connection
      because it has received data within a message that was not
      consistent with the type of the message (e.g., non-UTF-8 [RFC3629]
      data within a text message). */
	LWS_CLOSE_STATUS_POLICY_VIOLATION			= 1008,
	/**< 1008 indicates that an endpoint is terminating the connection
      because it has received a message that violates its policy.  This
      is a generic status code that can be returned when there is no
      other more suitable status code (e.g., 1003 or 1009) or if there
      is a need to hide specific details about the policy. */
	LWS_CLOSE_STATUS_MESSAGE_TOO_LARGE			= 1009,
	/**< 1009 indicates that an endpoint is terminating the connection
      because it has received a message that is too big for it to
      process. */
	LWS_CLOSE_STATUS_EXTENSION_REQUIRED			= 1010,
	/**< 1010 indicates that an endpoint (client) is terminating the
      connection because it has expected the server to negotiate one or
      more extension, but the server didn't return them in the response
      message of the WebSocket handshake.  The list of extensions that
      are needed SHOULD appear in the /reason/ part of the Close frame.
      Note that this status code is not used by the server, because it
      can fail the WebSocket handshake instead */
	LWS_CLOSE_STATUS_UNEXPECTED_CONDITION			= 1011,
	/**< 1011 indicates that a server is terminating the connection because
      it encountered an unexpected condition that prevented it from
      fulfilling the request. */
	LWS_CLOSE_STATUS_TLS_FAILURE				= 1015,
	/**< 1015 is a reserved value and MUST NOT be set as a status code in a
      Close control frame by an endpoint.  It is designated for use in
      applications expecting a status code to indicate that the
      connection was closed due to a failure to perform a TLS handshake
      (e.g., the server certificate can't be verified). */

	LWS_CLOSE_STATUS_CLIENT_TRANSACTION_DONE		= 2000,

	/****** add new things just above ---^ ******/

	LWS_CLOSE_STATUS_NOSTATUS_CONTEXT_DESTROY		= 9999,
};

/**
 * lws_close_reason - Set reason and aux data to send with Close packet
 *		If you are going to return nonzero from the callback
 *		requesting the connection to close, you can optionally
 *		call this to set the reason the peer will be told if
 *		possible.
 *
 * \param wsi:	The websocket connection to set the close reason on
 * \param status:	A valid close status from websocket standard, or
 *		LWS_CLOSE_STATUS_NO_STATUS to send a Close with neither a
 *		status nor \p buf in it
 * \param buf:	NULL or buffer containing up to 124 bytes of auxiliary data
 * \param len:	Length of data in \p buf to send
 */
LWS_VISIBLE LWS_EXTERN void
lws_close_reason(struct lws *wsi, enum lws_close_status status,
		 unsigned char *buf, size_t len);

/**
 * lws_ws_fail - Fail the connection over something the peer sent
 *
 * What RFC 6455 7.1.7 asks for when the peer breaks the protocol, or sends what
 * you can't accept.  Call this from a callback for something it sent, then
 * return nonzero from there.  The peer is sent a Close with the status and
 * \p buf, if the socket takes that at once, and the connection is dropped
 * without waiting for an answer.  What was still to be sent is lost.
 *
 * lws does this itself when a server breaks the protocol.  When a client does,
 * lws sends it a Close and waits for the answer, as with lws_close_reason(); a
 * connection over h2 or h3 is also closed like that, whichever end it is.
 *
 * \param wsi:	The websocket connection to fail
 * \param status:	A valid close status from websocket standard
 * \param buf:	NULL or buffer containing up to 124 bytes of auxiliary data
 * \param len:	Length of data in \p buf to send
 */
LWS_VISIBLE LWS_EXTERN void
lws_ws_fail(struct lws *wsi, enum lws_close_status status,
	    unsigned char *buf, size_t len);

/**
 * lws_ws_hold_close_answer - Finish sending before the peer's Close is answered
 *
 * lws answers a Close packet from the peer as soon as it can write, and no
 * message can go after that.  If you have more to send, or a big message just
 * written that a slow peer needs time for, call this with \p hold 1 from
 * LWS_CALLBACK_WS_PEER_INITIATED_CLOSE and return 0.  You then get your
 * writeable callbacks as before, the first one without asking for it, and can
 * lws_write() from them.  Once done, call this with \p hold 0 to have lws
 * answer.  Returning nonzero closes the connection without an answer.
 *
 * Nothing the peer sends meanwhile is read, so the connection's validity is no
 * longer checked either.  lws gives its answer a few seconds to go out, but does
 * not limit how long you hold it: a peer that reads nothing can make that
 * forever, unless you use lws_set_timeout().
 *
 * \param wsi:	The websocket connection whose peer sent a Close
 * \param hold:	1 to have lws wait with the answer, 0 to have it answer
 */
LWS_VISIBLE LWS_EXTERN void
lws_ws_hold_close_answer(struct lws *wsi, int hold);

/* what lws_ws_close_wait() can take as a sign that the peer is still busy */
enum lws_ws_close_wait_flags {
	LWS_WS_CLOSE_WAIT_TX		= (1 << 0),
	/**< it takes some of what was sent before our Close */
	LWS_WS_CLOSE_WAIT_RX		= (1 << 1),
	/**< it sends something */
};

/**
 * lws_ws_close_wait - Give a busy peer more time to answer our Close
 *
 * After it has sent your Close packet, lws waits for the peer's answer for the
 * context's timeout_secs, then it drops the connection.  A peer on a slow link
 * may need longer than that until it reads the Close, or until it has sent what
 * goes before its answer.  Call this just before you return nonzero from the
 * callback to close the connection, and the time starts again with each sign
 * in \p what that it is busy.  Once a peer that was slow has taken everything,
 * it may still have to read what its own system holds: with
 * LWS_WS_CLOSE_WAIT_TX, it gets three times as long as it has been behind for
 * that, but no more than two minutes.  How much the peer has taken is only known
 * on linux and macos, with tls only for mbedtls, and not for a connection over h2
 * or h3.
 *
 * A close that lws starts by itself, eg, since a client broke the protocol, is
 * never put off like this, unless you called this before.
 *
 * \param wsi:	The websocket connection that you are about to close
 * \param what:	LWS_WS_CLOSE_WAIT_... flags.  With LWS_WS_CLOSE_WAIT_RX, a peer
 *		that goes on sending can keep the connection as long as it likes
 */
LWS_VISIBLE LWS_EXTERN void
lws_ws_close_wait(struct lws *wsi, int what);

///@}
