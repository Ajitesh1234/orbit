# Task 12: identity and encryption

## Part A: identity
- Roles: admin, submitter, worker. A worker cannot submit or cancel jobs.
- One-time enrolment code gives each device its own random key, stored hashed. Admin can revoke it.
- Blocking follows the device, not the name or thread, and survives restarts.
- Submitters see only their own jobs.

## Part B: encryption
- HTTPS with `rustls`. Workers pin the server certificate fingerprint. Plain HTTP only on 127.0.0.1.
- Rate limits and size limits on every route.

Test every route with each role, a revoked key, and a wrong certificate. Write `docs/SECURITY.md` listing what is still not protected.
