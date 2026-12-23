# n1

Records the Dhaka Stock Exchange public price list and order books. Personal research data.
No trading code here. `collector.py` holds the DSE access code that `n1screen.py` uses (one request every 2 s).

## n1screen
Each run first writes `next_session.json` (next trading date and hours, from DSE) and commits it; two evening runs
refresh it daily. A run before the preset date exits; on the date DSE is checked again before collecting.

`n1screen.yml` runs `n1screen.py` on the same days: the DSE price list each minute and the books of the gainers, one
request per 2 s. Data collection only. Artifacts `n1screen-YYYY-MM-DD` (kept until the owner's daily run imports them) and `n1picks-...`
(the leaders of the day's last hour, read by the next runs).

## Contact
The User-Agent names this repository. Standard library Python only.
