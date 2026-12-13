# Project rules

- This repo IS the live Flask dashboard for the sailboat "Exit Strategy" (single
  environment since 2026-12-13; the old dev copy on port 5003 and the separate
  production copy in /home/mikemc/dashboard_api.py were retired).
  - Flask API: ~/dashboard-dev/dashboard_api.py (systemd: dashboard-api.service,
    127.0.0.1:5001, DEBUG_MODE = False, equipment automation runs here)
  - Frontend: ~/dashboard-dev/static-src/index.html, served by Flask; Nginx (:8080
    for the Cloudflare tunnel, :443 on the boat) proxies everything except
    /static/ (PWA icons + manifest, still in /var/www/dashboard/static) to 5001.
- Every edit is live:
  - static-src/index.html changes show up on the next page load.
  - Python changes take effect only when dashboard-api.service restarts. Never
    restart it without the user asking; tell them to run
    `sudo systemctl restart dashboard-api` (sudo needs their password).
- Before any change: commit or back up first (`git commit`, or a
  `*.bak-before-<feature>` copy) so it can be reverted at once. Prefer siloed,
  additive blocks over refactoring working code.
- Check Python with `python3 -m py_compile dashboard_api.py` before asking for
  a restart; a syntax error takes the boat's dashboard down.
- For a throwaway test server, run a copy on another port with automation off,
  and stop it afterwards; it must not send phone pushes or drive equipment.
