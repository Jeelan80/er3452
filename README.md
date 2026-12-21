# VTU InternYet Internship Monitor

Automated GitHub Actions monitor that checks VTU InternYet (`vtu.internyet.in`) every 5 minutes for internships transitioning from **Under Scrutiny** to **Apply Now**, and sends instant push notifications via [ntfy](https://ntfy.sh).

## How It Works

1. `internships.json` holds the watchlist of remaining internships (743 internships from `vtu_internships_list.pdf`, excluding the 122 already-active internships from `vtu_internships_apply_now.pdf`).
2. Every 5 minutes, `.github/workflows/monitor.yml` runs `monitor.py`.
3. `monitor.py` queries the VTU InternYet API (`https://vtuapi.internyet.in/api/v2/internships/{slug}`) concurrently and checks:
   - `is_closed_or_removed == false`
   - `is_application_enabled == true`
   - `company.is_application_enabled == true`
   - `company.is_under_scrutiny == false`
4. When an internship becomes available (**Apply Now**):
   - Sends a high-priority notification to ntfy topic `Vtu-Intership--Jeelan` (`https://ntfy.sh/Vtu-Intership--Jeelan`) with a direct clickable link.
   - Removes the internship from `internships.json` and records it in `notified.json`.
   - Commits and pushes the updated JSON files back to the repo so you never receive duplicate notifications.

## Subscribe to Notifications

In the **ntfy** mobile/desktop app or web client, subscribe to topic:

```
Vtu-Intership--Jeelan
```

## Local Testing

```bash
pip install -r requirements.txt
python monitor.py --dry-run
```
