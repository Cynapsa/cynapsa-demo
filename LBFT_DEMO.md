# Load balancing and fault tolerance demo

The separate `LB and FT` mesh has an additive implementation in
[lbft/README.md](lbft/README.md): one Client, two Orchestrators, two Files,
and **three Maps instances**. The Client submits a full natural-language
question to the Orchestrator. Its LangGraph model chooses Files, Maps, both,
or neither, then returns a grounded answer. It uses durable service-group
jobs and shared PostgreSQL conversation memory. Both Files installations read the existing regular demo's
`files/demo-data/file1.txt`. Maps uses the same Google Places search/details
tools as the regular demo, so activities such as indoor skydiving are not
limited to a four-category fixture. The original HTTP/Cynapsa RPC demo remains
unchanged.

Start with the README before running: the deployment-qualified SDK wheel,
four enrollment keys, applied service groups, and a shared database are
required for a live test. The included credential-free tests can run without
any of those services.
