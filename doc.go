// Package ocppqueue is the queue between the OCPP gateway and the OCPP core.
//
// The gateway holds the WebSocket of each station and the core applies the
// OCPP rules. They run apart and talk only through a [Queue]. The queue is a
// small port, with one driver for each queue server, so a team can use the
// server that it already runs. The queue never reads what it carries.
//
// # Four operations
//
// A [Message] has a key and a body. [Queue.Publish] puts it on a destination,
// which is any name that both sides agree on. [Queue.Receive] takes the next
// message of a destination as a [Delivery]. The receiver does its work, then
// ends the delivery with [Delivery.Ack]. When it cannot do the work, it gives
// the message back with [Delivery.Release].
//
// Several receivers can read one destination, in one process or in many. Each
// message goes to one of them. A destination needs no setup: it starts with
// the first message.
//
// # What every driver guarantees
//
//   - Order for each key. The messages of one key on one destination arrive in
//     the order in which the server stored them. So a message whose Publish
//     call returned before another Publish call started arrives first.
//   - One at a time for each key. A message does not arrive while an earlier
//     one of the same key and destination is still in work. So many receivers
//     can work at once without breaking the order of a key.
//   - At least once. A message stays on the queue until its Ack. When the
//     receiver releases it, or dies before the Ack, the message arrives again,
//     before any later one of its key. [Delivery.ID] stays the same, so a
//     receiver can skip a message that it has already applied.
//
// Messages of different keys have no order between them.
//
// # A receiver that loses its message
//
// A driver sees a receiver that stopped answering as dead. When such a
// receiver was only slow, two receivers work on one message for a moment. Ack
// tells the slow one with [ErrLost]. A receiver that saves state must therefore
// check that nobody else saved it in between.
//
// # Drivers
//
// Package redis is the driver for Redis and Valkey. Package memory keeps the
// messages in the process, for tests and for programs that run both sides in
// one process. Package driver selects a driver by the scheme of a URL. Package
// queuetest checks that a driver keeps the rules above.
package ocppqueue
