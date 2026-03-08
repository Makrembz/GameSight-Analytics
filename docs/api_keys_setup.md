# GameSight Analytics - API Keys Setup Guide

This guide explains where to create each API key, what to copy, and how to put everything into `.env`.

## 1) What you need

For GameSight, configure keys for:
- Twitch
- Reddit
- YouTube (Google Cloud)
- Steam

Required `.env` variables:
- `TWITCH_CLIENT_ID`
- `TWITCH_CLIENT_SECRET`
- `REDDIT_CLIENT_ID`
- `REDDIT_CLIENT_SECRET`
- `REDDIT_USER_AGENT`
- `YOUTUBE_API_KEY`
- `STEAM_API_KEY`

## 2) Twitch API key (Client ID + Client Secret)

Portal:
- https://dev.twitch.tv/console/apps

Steps:
1. Log in with your Twitch account.
2. Click **Register Your Application**.
3. Fill:
   - Name: `GameSightAnalytics`
   - OAuth Redirect URL: `http://localhost`
   - Category: Application Integration
4. Create app.
5. Copy:
   - **Client ID** -> `TWITCH_CLIENT_ID`
   - **Client Secret** -> `TWITCH_CLIENT_SECRET`

## 3) Reddit API key (PRAW)

Portal:
- https://www.reddit.com/prefs/apps

Steps:
1. Log in to Reddit.
2. Scroll to **Developed Applications**.
3. Click **create app**.
4. Choose type: **script**.
5. Fill:
   - name: `GameSightAnalytics`
   - redirect uri: `http://localhost:8080`
6. Create app.
7. Copy:
   - App ID (under app name) -> `REDDIT_CLIENT_ID`
   - Secret -> `REDDIT_CLIENT_SECRET`
8. Set user agent, example:
   - `REDDIT_USER_AGENT=GameSightAnalytics/1.0 by <your_reddit_username>`

## 4) YouTube API key (Google Cloud)

Portal:
- https://console.cloud.google.com/apis/library/youtube.googleapis.com

Steps:
1. Create/select a Google Cloud project.
2. Enable **YouTube Data API v3**.
3. Go to **APIs & Services -> Credentials**.
4. Click **Create credentials -> API key**.
5. Copy API key -> `YOUTUBE_API_KEY`.

Recommended restrictions:
1. In credential settings, set **API restrictions** to YouTube Data API v3.
2. Add app restrictions if possible.

## 5) Steam API key

Portal:
- https://steamcommunity.com/dev/apikey

Steps:
1. Log in with Steam account.
2. Register a key (domain can be `localhost` for local dev).
3. Copy the generated key -> `STEAM_API_KEY`.

## 6) Put keys in `.env`

Create `.env` in project root:

```env
TWITCH_CLIENT_ID=your_twitch_client_id
TWITCH_CLIENT_SECRET=your_twitch_client_secret

REDDIT_CLIENT_ID=your_reddit_client_id
REDDIT_CLIENT_SECRET=your_reddit_client_secret
REDDIT_USER_AGENT=GameSightAnalytics/1.0 by your_reddit_username

YOUTUBE_API_KEY=your_youtube_api_key
STEAM_API_KEY=your_steam_api_key

KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_GROUP_ID=gamesight-consumer-group
```

## 7) Validate keys quickly

```powershell
python -m ingestion.producers.twitch_producer
python -m ingestion.producers.reddit_producer
python -m ingestion.producers.youtube_producer
python -m ingestion.producers.steam_producer
```

If auth fails:
- check `.env` values
- verify API is enabled (YouTube)
- regenerate key/secret

## 8) Security best practices

- Never commit `.env`
- Never share secrets in screenshots/slides
- Rotate keys after demo
- Use separate keys for dev/prod

## 9) Quota tips

- Reduce YouTube request volume (`MAX_RESULTS`, polling interval)
- Increase Reddit polling interval if rate-limited
- For demo stability: start with Twitch + Reddit + YouTube

## 10) Troubleshooting

- `401` -> wrong key/secret
- `403` -> API not enabled, bad restrictions, or quota exhausted
- `429` -> polling too fast
- connection errors -> network/DNS issue
