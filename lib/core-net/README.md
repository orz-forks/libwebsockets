# Implementation background

## Client connection Queueing

By default lws treats each client connection as completely separate, and each is
made from scratch with its own network connection independently.

If the user code sets the `LCCSCF_PIPELINE` bit on `info.ssl_connection` when
creating the client connection though, lws attempts to optimize multiple client
connections to the same place by sharing any existing connection and its tls
tunnel where possible.

There are two basic approaches, for h1 additional connections of the same type
and endpoint basically queue on a leader and happen sequentially.

For muxed protocols like h2, they may also queue if the initial connection is
not up yet, but subsequently the will all join the existing connection
simultaneously "broadside".

### h2 servers that ask for fewer streams

Requests over the peer's `SETTINGS_MAX_CONCURRENT_STREAMS` stay queued until a
stream closes.  Some servers, eg, node's, reset streams with `ENHANCE_YOUR_CALM`
before that limit is reached.  Then lws opens only as many at once as the server
went on with, and one more each time that many have ended, or a second has gone
by, until it is back at the server's limit.  The stream that was reset fails to
the user code as with any other error: `lws_h2_get_peer_rst_status()` tells why,
and the user code decides if it can send the request again.

Node's server ends the connection, with all that is on it, when it resets more
than 100 new streams in a row like that.  So lws opens at most 100 after the last
one that it knows the server took, because it answered it, or because it answered
a PING sent after it and did not reset it.  That PING is only sent if requests
wait for their turn.  If the server did reset 100 in a row, those that wait go on
another connection.

Requests that the user code can't send again, such as POSTs, do not wait for that
while the server has not answered any of them, and at most a few others are open:
they have the best chance to be taken if they go at once.

Requests that wait go in the order they were made.  One made later waits behind them,
also if there is room for it already, or if it is a POST.

## h1 queueing

The initial wsi to start the network connection becomes the "leader" that
subsequent connection attempts will queue against.  Each vhost has a dll2_owner
`wsi->dll_cli_active_conns_owner` that "leaders" who are actually making network
connections themselves can register on as "active client connections".

Other client wsi being created who find there is already a leader on the active
client connection list for the vhost, can join their dll2 wsi->dll2_cli_txn_queue
to the leader's wsi->dll2_cli_txn_queue_owner to "queue" on the leader.

The user code does not know which wsi was first or is queued, it just waits for
stuff to happen the same either way.

When the "leader" wsi connects, it performs its client transaction as normal,
and at the end arrives at `lws_http_transaction_completed_client()`.  Here, it
calls through to the lws_mux `_lws_generic_transaction_completed_active_conn()`
helper.  This helper sees if anything else is queued, and if so, migrates assets
like the SSL *, the socket fd, and any remaining queue from the original leader
to the head of the list, which replaces the old leader as the "active client
connection" any subsequent connects would queue on.

It has to be done this way so that user code which may know each client wsi by
its wsi, or have marked it with an opaque_user_data pointer, is getting its
specific request handled by the wsi it expects it to be handled by.

A side effect of this, and in order to be able to handle POSTs cleanly, lws
does not attempt to send the headers for the next queued child before the
previous child has finished.

The process of moving the SSL context and fd etc between the queued wsi continues
until the queue is all handled.

If the app closes the leader, with `lws_set_timeout(wsi, PENDING_TIMEOUT_USER_OK, ...)`
or by returning nonzero from `LWS_CALLBACK_TIMER`, what is queued on it looks for
another connection to share, or the first of them makes one.

If the leader's connect times out, be it for the dns, the server, its tls handshake or a
proxy, those queued on it since it began are given up with it: each hears
`LWS_CALLBACK_CLIENT_CONNECTION_ERROR` with the same reason.  They had the same time, and
would only wait as long once more.  Those that came later, after a tenth of that time or
more, share another connection.  If the connection fails in another way, all of them are
closed with it, and the user code decides if it tries them again.

### several h1 connections side by side

So a response that takes long holds up everything queued behind it, and one that
does not end, eg, an event stream, does for ever.  If the vhost was created with
`info.client_h1_parallel`, a request that finds every connection to the endpoint
busy makes its own instead, and is an "active client connection" like the first.
There is no limit on how many.  Later requests go on the ones that became idle,
and those not used again close after their `keep_warm_secs`.  There can be
thousands, so the ones a request found busy move to a list of their own, and come
back when their response is complete: the next request does not look at them.

A tls connection does not know if it will be h1 until alpn, and if it is h2
everybody can share it.  So the first one to an endpoint is still waited for: if
it is h1, what queued on it is restarted once its request was sent.

## muxed protocol queueing and stream binding

h2 connections act the same as h1 before the initial connection has been made,
but once it is made all the queued connections join the network connection as
child mux streams immediately, "broadside", binding the stream to the existing
network connection.

If an h2 connection closes that was up, eg, the server or the network cut it, those
still queued on it look for another to share, in the order they came.  Those that
are streams already, but of which nothing was sent, are closed with it:
`lws_h2_get_peer_rst_status()` says `H2_ERR_REFUSED_STREAM`, so the user code can
send them again whatever they ask for.

The same goes for a GOAWAY without an error, on h2 or h3: those still queued look for
another connection to share.  The streams that it says the server did not process are
closed, with that status, and nothing queued takes their place.

An h3 connection is queued on in the same way while quic's handshake is under way,
if the request that opens it set `LCCSCF_PIPELINE` too.  If quic does not come up,
that request starts over on tcp.  Whenever an h3 connection ends, also before it was
up, those still queued on it look for another to share.

The grace that quic has to get an answer from the server, before the request goes on
over tcp, is for all the attempts on that server together.  One that is given up
before its grace is over, eg, since the app has a shorter deadline, leaves the rest
of it to the next.  An answer gives the server the whole grace again.
