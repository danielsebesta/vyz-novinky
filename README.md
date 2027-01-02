# Novinky z ČR a světa

Python skript pro neustále aktualizovanou sadu otázek o aktuálním dění do hry [Vyzyvatel.com](https://vyzyvatel.com). Data z 20+ webů zpracovávají modely GPT-5.4 mini a GPT-5.4.

**Sada:** [Novinky z ČR a světa](https://vyzyvatel.com/dashboard/sets/5402)

## Jak to funguje

Pipeline se spouští každý den v naplánovaný čas (výchozí 11:00 CET) a prochází 6 kroky:

1. **Scraping** — stáhne články z desítek českých zpravodajských RSS feedů (u krátkých perexů stáhne celý článek) s rate limitingem per doména, rotací User-Agent a volitelným SOCKS5 proxy přes Cloudflare WARP
2. **Extrakce faktů** — mini model vytáhne konkrétní fakta (čísla, jména, místa, výsledky)
3. **Kategorizace** — hybridní přístup: Python keyword matching pro ~80 % faktů, mini model pro zbytek. 8 kategorií (politika, sport, ekonomika, technologie, kultura, věda, společnost, svět)
4. **Generování otázek** — GPT-5.4 vytvoří 20 výběrových a 20 tipovacích otázek (číselné, nejvýš 6 textových a 3 mapové se souřadnicemi z OpenStreetMap) s validací, korekturou modelem, deduplikací a backfillem
5. **Upload** — ve 12:00 odešle otázky do Vyzyvatel API
6. **Cleanup** — smaže otázky starší než 7 dní

## Požadavky

- Docker
- OpenAI API klíč(e) s free tier přístupem
- Vyzyvatel API klíč + ID sady
- (volitelně) Discord webhook pro notifikace
- (volitelně) Cloudflare WARP config pro proxy fallback

## Environment variables

| Proměnná | Povinná | Popis |
|---|---|---|
| `OPENAI_API_KEY` | Ano | Primární OpenAI API klíč |
| `OPENAI_API_KEY2` | Ne | Sekundární API klíč pro rozložení token budgetu |
| `VYZYVATEL_API_KEY` | Ano | Vyzyvatel API klíč |
| `VYZYVATEL_SET_ID` | Ano | ID sady otázek |
| `DISCORD_WEBHOOK_URL` | Ne | Discord webhook pro denní reporty |
| `DISCORD_DASHBOARD_MSG_ID` | Ne | ID Discord zprávy pro live dashboard |
| `WG_CONF_BASE64` | Ne | Base64-encoded WireGuard/WARP config pro proxy fallback |
| `XP_API_KEY` | Ne | Klíč Experiential Labs (experientiallabs.ai) pro záložní modely |
| `MINI_MODELS` | Ne | Modely pro extrakci oddělené čárkou v pořadí zkoušení, `xp:` = Experiential |
| `PREMIUM_MODELS` | Ne | Totéž pro generování otázek |
| `DRY_RUN` | Ne | `true` pro otestování všech připojení bez generování |

## Spuštění

```bash
docker build -t daily-quiz .
docker run -d \
  -e OPENAI_API_KEY=sk-... \
  -e OPENAI_API_KEY2=sk-... \
  -e VYZYVATEL_API_KEY=... \
  -e VYZYVATEL_SET_ID=... \
  -e DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/... \
  -e WG_CONF_BASE64=$(base64 -w0 wg.conf) \
  -v quiz-data:/app/daily_questions \
  daily-quiz
```

## Dry run

Otestuje všechna připojení bez generování otázek:

```bash
docker run --rm -e DRY_RUN=true -e OPENAI_API_KEY=... daily-quiz
```

Testuje: wireproxy tunel, OpenAI API klíče, všechny RSS feedy, scraping (přímý + proxy) a Vyzyvatel API.

## Náklady

Navrženo pro provoz v rámci OpenAI free tier limitů se 2 API klíči:

- GPT-5.4 mini: ~300K–600K (odhad) / 2.5M tokenů na klíč denně
- GPT-5.4: ~55K–160K / 250K tokenů na klíč denně

Záložní modely: bez `XP_API_KEY` se přeskočí. Nejdřív se zkouší bezplatné varianty (`:free`), placené (`gpt-6-luna`, `claude-haiku-5.5`, `glm-5.3-flash`) strhávají kredity, pokud je účet má.

## Licence

MIT
