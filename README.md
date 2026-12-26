# n1

Records the Dhaka Stock Exchange public order books (market depth). Personal research data. No trading code here.
`depth01.yml` runs `collector.py` on DSE trading days: every traded equity's book, round after round through the whole
session, one request every 2 s. Data collection only. Artifacts `depth01-YYYY-MM-DD` are kept until the owner's daily
run imports them. Each run first writes `next_session.json` (next trading date and hours, from DSE).

## Contact
The User-Agent names this repository. Standard library Python only.
