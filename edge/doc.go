// Package edge is the service the apps reach instead of the servers behind
// the load balancer: a proxy that forwards each gRPC call to the endpoint its
// method is routed to. This doc is its spec.
//
// It is an HTTP/2 reverse proxy, built on net/http and
// httputil.ReverseProxy, and not a gRPC server. gRPC is HTTP/2 with the
// method in the path, so the edge routes by the path and copies headers,
// bytes and trailers both ways without taking a message apart. A call
// through it behaves for the app as one made to the backend directly, and
// nothing about a service has to be known here: moving one, or a single RPC,
// to another endpoint is a configuration change.
//
// # Running it
//
// The package is a library. The parent application runs it as a process of
// its own, separate from the servers behind it:
//
//	server, err := edge.NewServer(log, metrics, ocp_client.ResolveIPAddr, config)
//	go server.Serve(listener)
//	...
//	err = server.Shutdown(ctx)
//
// From an OCP app, build and Serve in Init, and Shutdown in Drain. Shutdown
// takes the whole of its spread (10 seconds unless WithShutdownSpread says
// otherwise), so ctx and whatever stops the process must allow a few seconds
// more than that.
//
// Config says where calls go. It is read once: a change takes a restart, and
// NewServer refuses a configuration with anything wrong in it. A test of the
// parent's can build its real configuration with NewRouter and check where
// each method goes with Router.Route.
//
// The edge is meant to sit between two Application Load Balancers, which
// must be set up for it:
//
//   - The one in front forwards gRPC to it, with WithTLS or in plaintext, and
//     appends the app's address to x-forwarded-for (the append mode, which is
//     the default). Its health check is grpc.health.v1.Health/Check, expecting
//     status 0.
//   - The one behind, which is the endpoint, leaves x-forwarded-for as it
//     gets it (the preserve mode), so that backends go on trusting one proxy.
//     Only the edge may reach it, because backends trust the address they are
//     given.
//
// The resolver must fit what is in front, since it decides what address
// every backend believes. One that reads the connection instead of the
// header works too, for when apps connect directly.
//
// # A call's steps
//
// Every call goes through the same steps, and one that fails a step is never
// forwarded:
//
//  1. Its path is checked: exactly "/package.Service/Method", as it was sent,
//     in letters, digits, dots and underscores. Anything else is refused with
//     UNIMPLEMENTED. The gRPC health service is answered here and is never
//     forwarded: Check says whether the edge itself takes calls, and its
//     other methods are UNIMPLEMENTED.
//  2. The app's address is read with the resolver. If it can't be, the call
//     is refused with INTERNAL, logged as an error and counted.
//  3. Custom logic runs: the checks given with WithChecks, of which there are
//     none yet.
//  4. The first route that matches the whole method picks the endpoint. If
//     none does, the call is refused with UNIMPLEMENTED.
//  5. The call is proxied.
//
// # What it guarantees
//
//   - All four kinds of call work, with their metadata, trailers, status and
//     status details as they were sent, but for a few names listed at the
//     end. That includes user-agent, which backends read the app's version
//     from. An answer is passed on as it comes.
//   - Acquiring a connection takes at most five seconds from receipt,
//     including queueing. An earlier request deadline or valid grpc-timeout
//     wins (DEADLINE_EXCEEDED). The edge limit gives UNAVAILABLE and never
//     limits a stream. The backend gets the remaining grpc-timeout rounded
//     up to fit eight digits. Malformed values pass through unchanged.
//   - A call the app gives up on is cancelled at the backend.
//   - Backends get exactly one x-forwarded-for value, the resolved address.
//     What the app sent as one never reaches them.
//   - The internal RPC key (internalrpc.APIKeyHeaderName) is removed from
//     every call, so no route, however broad, opens an internal RPC. A new
//     header that gives such access must be removed here too (rewrite).
//   - :authority is the endpoint's own address, not the name the apps use.
//   - A backend that can't be reached, or is lost in the middle of a call,
//     is UNAVAILABLE. A stream the backend resets gets the code a gRPC client
//     gives that. Only a backend's own answer is ever a success.
//   - No connection to an endpoint carries more calls than
//     EndpointConfig.MaxStreamsPerConnection, or than the peer announces if
//     that is less, and no call waits for another to end (see pool).
//   - What a call holds in memory is bounded and small: up to 64 KB in each
//     direction that the other side hasn't read yet, a 4 KB buffer its answer
//     is copied through, and a 16 KB one that Go's client copies its request
//     through. An idle stream holds only the last two.
//   - Nothing of a body is logged, nor any header's value, nor an app's
//     address. Bodies can hold social security numbers.
//
// # Sizing endpoint pools
//
// Each replica admits 2048 calls per endpoint including up to 512 FIFO
// waiters by default. At most 32 connections are open, opening or closing, with
// up to four simultaneous dials. Calls wait only for opening capacity.
// A freed slot goes to the oldest waiter. Calls that would exceed the
// active-call or waiter limit get RESOURCE_EXHAUSTED. The same applies
// when no socket can take a call and no more can open. Local health and
// other pools keep running.
//
// Existing streams keep running unless the peer sends GOAWAY and the
// pool needs a replacement. After two seconds of grace from observing
// GOAWAY, the first otherwise admissible call blocked by the socket cap
// forces the oldest draining connection to close if no dial or close is
// in progress. The triggering call is still refused. Remaining streams
// on that connection can end with UNAVAILABLE. The socket counts toward
// the cap until close returns. Only then can new demand open a replacement,
// and the pool waits at least 500 ms before forcing another close.
//
// These are starting values without production measurements. Four opens
// at 128 streams cover a burst of 512 (including a 500-stream reconnect).
// Spare sockets allow lower peer limits and turnover. More dials reduce
// cold-start latency but increase handshake load. Longer queues absorb
// bursts at the cost of memory and time spent waiting. At 2048 calls,
// 64 KiB windows allow 128 MiB per direction before buffers, headers and
// transport overhead. Sum memory and socket limits across endpoints,
// leave room for inbound connections and other descriptors, and multiply
// by replicas when sizing backend capacity. See Config for overrides.
//
// A peer that ignores Go's reset PINGs can leave places charged against
// the stream limit until the connection closes. Long streams can delay
// idle retirement, so allow headroom for these places. The pool rechecks
// apparently full connections with spare local slots every 250 ms without
// sending frames. It never overrides the transport's in-flight count.
//
// After a failed open, new demand without an available slot or ongoing
// dial gets UNAVAILABLE. The first such call after cooldown starts one
// shared probe. Overlapping failures start one 100 ms cooldown. It doubles
// with each failed probe, with ±20% jitter and a hard 2 s cap. A usable
// open resets it. Pools never probe without demand or replay an RPC.
//
// # Metrics
//
// Each finished call counts in Edge/Calls/<endpoint>/<code> and is timed in
// Edge/Duration/<endpoint>/<code>. The endpoint is "(none)" for a call
// refused before it had one. The code is the gRPC status the app gets, by
// name, such as OK or NotFound; one that gRPC doesn't define is Other. The
// method is never part of a metric, since an app can make up any number of
// them, and backends trace each method anyway. Calls refused for an
// unreadable address also count in Edge/UnreadableClientAddress. The edge's
// own health check isn't counted.
//
// Each serving replica sends ten samples per configured endpoint per
// second, including zeros. Edge/Active/<endpoint> includes Edge/Waiting,
// the queue length. Edge/OldestWait is the age of its head (zero if empty).
// Edge/Open counts established sockets and Edge/Dialing counts opens in
// progress. Each has the same endpoint suffix. Use averages or maxima,
// not sums over time. Subsecond bursts can fall between samples.
//
// Edge/Capacity/<endpoint> samples the limits after defaults. Divide Active
// and Waiting by their respective /Active and /Waiting limits. Waiting calls
// already count toward Active. Open plus Dialing uses the /Connections budget,
// and Dialing alone uses /Dialing. The configured /StreamsPerConnection is
// a ceiling. A peer can advertise fewer streams.
//
// Edge/DialFailures/<endpoint> counts failed opens. Edge/Rejected/<endpoint>
// counts overload refusals. Each also counts under exactly one suffix in
// admission order. /ActiveLimit means assigned plus waiting reached the cap,
// /WaiterLimit means the queue was full, and /ConnectionLimit means no stream
// was free and no more connections could open, including for queued calls
// left without a place after the last dial. Sum the three reason counts over
// the same interval and replicas to match the endpoint total.
//
// Every attempt contributes one duration to
// Edge/Acquisition/<endpoint>/<outcome> through reservation or failure,
// excluding backend service time. Outcomes are OK, Canceled,
// DeadlineExceeded, ResourceExhausted and Unavailable. Durations use the
// provider's units (whole milliseconds in New Relic).
//
// # What it leaves out
//
//   - Retries. A call caught by a closing connection fails with UNAVAILABLE,
//     and the app decides.
//   - Shared state. Connections and recovery state are local, so any
//     instance takes any call and the edge grows by adding instances.
//   - Reading messages. A later check may need the first one.
//   - Service discovery and balancing. An endpoint is one address, and the
//     load balancer there must spread calls, not connections: the edge fills
//     a connection before it opens another.
//   - Retiring incoming connections by age, which apps connecting directly
//     would need so that new instances get their share.
//   - HTTP/2 health pings to endpoints, because an Application Load Balancer
//     isn't documented to answer them. A dead peer is noticed by TCP
//     keepalive, or when it stops taking what is sent.
//
// And where a call through it can differ from a direct one:
//
//   - A stream cut halfway through a message, by a lost backend or by
//     Shutdown, leaves the app half a message and an UNAVAILABLE status. Some
//     clients report the half message (INTERNAL in grpc-go) rather than the
//     status.
//   - An app that isn't reading its stream when Shutdown ends it gets a reset,
//     which is INTERNAL, and not a status (see Server.Shutdown).
//   - What an app sees of a server lost behind a load balancer is what the
//     load balancer makes of it, as it was before there was an edge. If that
//     is a reset, it is often INTERNAL.
//   - HTTP doesn't allow a few names in trailers, such as "authorization" and
//     "content-type", so a backend's trailing metadata by such a name is
//     dropped. Nor is metadata named "trailer" passed on, in either
//     direction: in HTTP that announces trailers.
//   - HTTP/2 forbids headers about the connection: "connection",
//     "keep-alive", "proxy-connection", "transfer-encoding" and "upgrade".
//     gRPC servers let metadata by most of those names through. Here it makes
//     a request fail with INTERNAL, and is dropped from an answer.
//   - "expect: 100-continue" is dropped from a request, and a "cookie" with
//     several pairs arrives as one value for each, as HTTP/2 allows.
package edge
