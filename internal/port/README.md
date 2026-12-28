# port

Package `port` holds the checks that every driver of this module makes before it
does its work: a destination and a key must not be empty. So the drivers refuse
the same messages, with the same `ocppqueue.ErrInvalidMessage`.

It is internal. A driver in another module makes the two checks itself, and
[`queuetest`](../../queuetest) tells it when they are missing.

[Back to ocppqueue](../../README.md)
