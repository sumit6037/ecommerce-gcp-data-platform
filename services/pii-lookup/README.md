# Audited contact lookup

Run the shared image with `SERVICE=pii-lookup`. Cloud Run invocation is granted only to
the configured support group by default. Initial setup can explicitly select an individual
support user with `persona_identity_type = "user"`. The application additionally verifies the signed identity
token against its configured audience. Analysts and pipeline identities receive no invoker grant.

`GET /v1/customers/CUST-N` returns the current name, email, phone and address. Every
application-level attempt records caller identity, customer token, time and outcome.
Cloud Run platform denials are captured in platform audit/request logs before application
code runs. An application audit write must succeed before a contact response is returned.

Local development requires an explicit `LOCAL_SUPPORT_TOKEN`; it is not a cloud auth path.
