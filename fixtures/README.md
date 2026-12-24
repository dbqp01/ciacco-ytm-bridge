# Neutral v1 protocol fixtures

The JSON in this directory is synthetic interoperable protocol data, dedicated
to the public domain under CC0-1.0. It contains no provider response, music,
private account information, credentials, or implementation source code.

`bridge-v1-contract.json` is copied byte-for-byte into consuming host test
fixtures. Each repository tests its own implementation against this data; there
is no cross-repository runtime dependency. `errorResponses` and `homeProgress`
describe producer output, whereas `consumerErrors` and invalid phase sequences
exercise defensive consumer behavior. A future protocol revision must be explicit.
