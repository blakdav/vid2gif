# vid2gif

A self-hosted web app for converting video clips to GIFs. Built with Flask and FFmpeg, runs in Docker. Includes a file size estimator for use in sharing GIFs to platforms with file size limits, such as Discord and GitHub.

## Features

- Drag and drop a video, or browse for one (mp4, mov, avi, mkv, webm, wmv, flv, m4v)
- **Big files start fast.** Trim an MP4, MOV or M4V while it uploads, and the part you chose uploads first. You can size and convert it while the rest uploads in the background. Other formats, and MP4s without a single index, need the full upload first
- Adjustable FPS (1–50 for GIF, 1–60 for WebM) and output width (120–960px)
- Visual trim slider with dual handles to set start and end points. Supports manual timestamp input in h:mm:ss format for precise control on long videos
- **Real output sizes, not guesses.** The video uploads once, as soon as you pick it. The app converts short samples to show a size range, then converts the clip in the background to show the exact size. By then the file is ready, so getting it is instant
- **The size updates live** as you move the FPS, width and trim sliders, then settles on the exact number
- **Fit to a size limit** (10 MB unless you change it, or no limit) at 10, 20, 30 or 60 fps, or any exact frame rate. Finds the largest width that fits under the limit at that frame rate. Rates above the video's own are turned off. For GIF, 60 gives you 50, because players slow down anything faster
- High quality GIF output using FFmpeg 2-pass palette generation, or WebM with sound
- Inline preview with one-click download
- Sequential conversions without page refresh, with a history of previous conversions in the session
- Mobile friendly; supports video capture and gallery selection from mobile browsers

## Usage

Point your browser at the app, drop in a video, adjust your parameters and trim your clip. The size updates after each change. Then hit Convert, or pick a frame rate under Fit to to have the width chosen for you.

Clips over 60 seconds, or with an estimated size over about 60 MB, only get a size range until you hit Convert.

## Storage

Uploaded videos and their conversions are kept in `/app/uploads` inside the container while you work on them. They are deleted when you close the page or pick another video, after an hour without use, and when the container starts. Leave enough free disk space for the videos you upload.

Clips of 60 seconds or less also get a small lossless working copy there, so the original is decoded only once per trim.

## Performance

FFmpeg uses every CPU core the container can see, and Docker doesn't limit that by default. More cores mostly help 4K video. There's no GPU support: a GPU can't make GIFs, only decode the video, which already happens just once per trim.

## Scripting

`POST /convert` uploads and converts in one request:

```
curl -F file=@clip.mp4 -F fps=10 -F width=480 -F start_time=0 -F duration=5 -F format=gif \
  http://localhost:5757/convert -o clip.gif
```

## Security

**This app has no authentication, no authorization, and no rate limiting.**

- Do not expose this to the public internet
- Anyone with network access to the app can upload files and trigger FFmpeg conversions on your server
- No input sanitization beyond basic file extension checking is guaranteed

## Stack

- **Backend**: Python / Flask
- **Conversion**: FFmpeg (2-pass palette GIF encoding)
- **Frontend**: Vanilla HTML/CSS/JS, no dependencies
- **Container**: Docker
