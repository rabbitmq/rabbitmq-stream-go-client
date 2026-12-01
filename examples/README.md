Stream examples
===
 - [Reliable getting started](./getting_started/getting_started.go) - The structures you need to start.
 - [Getting started](./getting_started/getting_started.go) - Producer and Consumer example without reconnection
 - [Offset Start](./offsetStart/offset.go) - How to set different points to start consuming
 - [Initial Offset](./initialOffset/initial_offset.go) - Create a stream whose first offset is not 0 (`SetInitialOffset`, RabbitMQ 4.4.0 or more)
 - [Offset Tracking](./offsetTracking/offsetTracking.go) - Manually store the consumer offset
 - [Automatic Offset Tracking](./automaticOffsetTracking/automaticOffsetTracking.go) - Automatic store the consumer offset
 - [Getting started TLS](./tls/getting_started_tls.go) -  A TLS example. ( you can run `make rabbitmq-server-tls` to create a tls single rabbitmq node )
 - [Deduplication](./deduplication/deduplication.go) -  Deduplication example, run it more than one time, and the records <br />
   won't change, since the server will handle the deduplication.
 - [Using a load balancer](./proxy/proxy.go) - An example how to use the client with a TLS load balancer.<br />
   Use the [RabbitMQ TLS cluster](../compose) to run a TLS and no TLS cluster. <br />
   For more details: https://blog.rabbitmq.com/posts/2021/07/connecting-to-streams/
 - [Sub Entries Batching](./sub-entries-batching/sub_entries_batching.go) - Sub Entries Batching example
 - [Stream Filtering](./filtering/filtering.go) - Stream Filtering example
 - [Single Active Consumer](./single_active_consumer) - Single Active Consumer example
 - [Reliable](./reliable) - Reliable Producer and Reliable Consumer example
 - [Super Stream](./super_stream) - Super Stream example with Single Active Consumer
 - [Reliable Super Stream started](./reliable_super_stream_getting_started) - Reliable Super Stream getting started example
 - [Manual Credit](./manual_credit) - Manual Credit strategy example
