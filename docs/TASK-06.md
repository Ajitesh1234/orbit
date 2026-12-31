# Task 06: worker messages and a simple web page

Keep it small. No new crates, no React or npm (that comes later), no new features beyond this file. Keep PROGRESS.md updated.

## Part A
1. The worker prints one line, with the time, when it: starts, gets a block, finishes it, drops or abandons it, loses the server, reconnects, and stops. Never print the token.
2. `GET /jobs`: the latest 20 jobs, newest first, with the same fields as `GET /jobs/{id}`.
3. `GET /`: one HTML file with inline CSS and JS, built into the coordinator with `include_str!`.
   - A token box. Keep the token in memory only.
   - A form for seed and blocks.
   - A job list with status, a progress bar, pi when done, and a Cancel button. Refresh every 2 s.
   - Clear messages for a wrong token and an unreachable server.

Only `GET /` is public. Every other route still needs the token. Show server text with `textContent`, never `innerHTML`.

Tests: `/` works without a token; `GET /jobs` needs one and lists jobs newest first. Then stop and report.

## Part B (only if asked)
`GET /workers` (name, seconds since last seen, current job and block; kept in memory) and a table of them on the page.
