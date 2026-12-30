# Changelog

## 1.12.0

- `posts.validate(user, platforms, kind=..., ...)`: runs the publish checks for each network without publishing,
  storing or counting anything. Takes the same fields as the publish methods; name media by id (`video_media_id`,
  `photo_media_ids`, `document_media_id`) or URL (`video`, `photos`, `document`), and for a URL say what it holds in
  `media` (`size_bytes`, `duration_seconds`, `width`, `height`). Returns `ok` and each network's errors and warnings.
- `short_links.create / list / get / delete`: short links to an address with UTM tags, with clicks per day.
- `bio.get / set / add_link / remove_link`: a profile's link-in-bio page and its links, with their clicks.
- `evergreen.list / get / set / stop`: send a published post again every few weeks.
- `templates.list / get / create / update / delete`: saved captions, hashtag groups and first comments.
- `clips.create / get / list / wait`: AI clips cut from a long video into the media library.
- `competitors.list / add / history / remove`: public YouTube, Bluesky and Mastodon accounts and their numbers
  per day.

## 1.11.0

- `tiktok.inbox_cleared(username)`: when TikTok says an account's inbox is full, Reelspan now pauses posts to that
  inbox (`post_mode="MEDIA_UPLOAD"`) and refuses new ones at once with HTTP 409 and `error_code` `tiktok_inbox_full`
  (with `paused_since` and `next_test_at`), instead of sending each one to be refused. One post an hour is let
  through to test the inbox, and the pause lifts when TikTok takes it. Call `inbox_cleared` after posting or deleting
  the drafts in the TikTok app to resume at once. Direct posts are never paused.
- `accounts.health()`: each TikTok account has `inbox_paused` (`since`, `next_test_at`, `message`) while it is
  paused, and `ok` is False.

## 1.10.1

- Removed `media.create_upload_link` and `media.get_upload_link`, added in 1.10.0: the upload-link endpoints
  were withdrawn before anyone could use them.

## 1.10.0

- `media.create_upload_link(kind=..., max_files=..., note=...)`: a one-time page, valid an hour, where someone drops
  photos, videos or PDFs into your workspace without signing in. Send them its `url`; `media.get_upload_link(id)` then
  lists what arrived, with a `media_id` for each file to post with. `status` is `done` once they pressed Done.

## 1.9.0

- `connect.oauth_start("instagram", login="instagram")`: connect Instagram with Instagram's own login, for a Business or Creator
  account with no Facebook Page. Without `login` (or with `facebook`) it goes through the linked Facebook Page.
- `instagram.accounts()`: `page_id` is `null` for accounts connected without a Facebook Page.

## 1.8.0

- `offers.get()`: the seasonal offer while one runs (`label`, `code`, `ends_at`, `applies_to` `yearly` or `all`,
  applied at checkout on its own on the billing page at `checkout_url`), the discount on this workspace's
  subscription (`your_discount`), its `plan` and `can_upgrade`. `offer` and `your_discount` are `None` when there is
  none.

## 1.7.0

- `profiles.update(username, display_name=..., image=..., image_url=..., remove_image=True)`: edit a profile's display
  name and give it a picture (PNG, JPEG, WebP or GIF up to 5 MB, as a path, `(name, bytes)` or a public link). The
  picture is cropped to a square and kept as a 256x256 WebP; `remove_image=True` removes it.
- Profiles now have `image_url`: the profile's picture, or `None`.
- Media library: `library.list` takes `q`, `sort` (`newest`, `oldest`, `largest`, `smallest`, `name`) and `cursor`
  (the previous page's `next_cursor`), and each file has `used_in_posts`. New `library.rename(media_id, title)` and
  `library.remove_many(media_ids)`.

## 1.6.0

- Medium: publish stories to your Medium account or a publication. Connect it with
  `accounts.connect(username, "medium", token=..., publication=...)`, then post with `posts.text` and the
  `medium_*` settings: `medium_title`, `medium_tags` (3 kept), `medium_canonical_url`, `medium_publish_status`
  (`public`, `draft` or `unlisted`), `medium_license` and `medium_notify_followers`.

## 1.5.0

- `reframe.edit(reframe_id, scenes)`: correct a reframe scene by scene, for free: follow a different person, show a
  scene whole, stack two people (tall shapes), keep a point in the picture, or `"auto"` to undo.
- Each of a reframe's `scenes` now has its `index`, the `faces` in it, who speaks from when (`speakers`) and the `edit`
  applied; `layout` can be `split`; `editable` says whether it can be corrected.
- Reframing now hears who speaks and watches whose lips move, cutting to each speaker as they start.
- Reframing costs one AI credit per started minute of video, for each shape.

## 1.4.0

- AI reframing: `posts.video` takes `reframe=True` (the video in the shape each network shows best), `aspects`
  (a shape per network, e.g. `{"youtube": "9:16"}`) and `reframe_fill` (`"blur"` or `"black"`).
- `reframe.create`, `get`, `list` and `wait`: reframe a video on its own, to preview it or keep it in the library.
- `preferences.set(reframe=True)` reframes every video post by default.

## 1.3.0

- `instagram.accounts(username)` and `instagram.select_account(username, account_id)`: when several Instagram
  accounts were shared with a connection, list them and choose the one the profile posts to.

## 1.2.0

- `accounts.health(username)`: checks live that each connected account is still signed in, and when its access runs
  out (`ok`, `signed_out`, `expiring`, `not_checked` or `error`).
- `posts.status` takes `wait_seconds` (up to 120) to answer once every network has finished; `posts.wait` uses it, so
  it makes a few calls instead of polling every 5 seconds.
- Works with the API's new fields without changes: `{youtube.post_url}` links between the networks of one post,
  `{network}_caption`, uploaded thumbnails (`youtube.set_thumbnail(media_id=...)`), and `analytics.post` now returns
  each network's `readings` (24h, 72h, 7d) and `over_time`.

## 1.1.0

Covers the rest of the v1 API.

- Comments: `comments.list` (and `comments.all` to page through), `create`, `reply`, `private_reply`, `moderate`
  (hide, like, approve, hold, edit, ban the author…) and `delete`.
- Direct messages: `dms.conversations` and `dms.send`.
- AutoDM monitors: `autodms.start`, `list`, `get`, `logs`, `pause`, `resume`, `stop`, `check` and `delete`.
- Live posts: `posts.edit`, `posts.unpublish` and `posts.repost`; `posts.retry` takes `scheduled_date` to retry later.
- YouTube: `youtube.subtitles.list/add/delete` (a file, text or URL) and `youtube.set_thumbnail`.
- Network choices: `facebook.pages/select_page/clear_page/page_info/update_page_info`,
  `linkedin.pages/select_page/clear_page`, `google_business.locations/select_location/clear_location`,
  `pinterest.boards/sections/create_section/save_pin` (and `create_board` takes a description and privacy),
  `tiktok.creator_info`, `reddit.posts`.
- Analytics: `analytics.post_by_id` (any post, by the network's id) and `analytics.impressions` (totals over a period).
- Scheduled posts: `scheduled.preview` (signed media links) and `scheduled.thumbnail`.
- Account: `activity()`, `permissions()`, `publishing_limits()` and `preferences.get/set`.

## 1.0.2

- Removed captions from a video file (`POST /v1/ai/video-captions` is gone). Upload the video, then write captions
  from its media id with `ai.write_captions(media_id=...)`.

## 1.0.1

- Dropped Whop, Listmonk, Nostr and Lemmy, which Reelspan no longer supports.

## 1.0.0

First public release.

- Every endpoint of the v1 API: posts (video, photos, text, document), status, retry, history with paging, scheduled
  posts, the queue, media and the library, analytics and reports, approvals, AI captions, Pinterest boards, account and
  profile webhooks, connect links, OAuth starts and connecting credential networks.
- Every network Reelspan supports.
- Retries with backoff on network errors, 408, 409, 429 and 5xx, honouring `Retry-After`; POSTs are retried only with
  an idempotency key, and every post gets one automatically.
- Large files go to storage in parts, three at a time, with progress and per-part retries.
- Standard library only, fully typed (py.typed); Python 3.10+. Large files are read from disk in parts, never whole.
- `ReelspanError` (status, code, retry_after) and `ReelspanConnectionError`; `verify_webhook` for signed webhooks.
