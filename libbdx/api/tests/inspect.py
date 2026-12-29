"""What files say about themselves, checked on files made by ffmpeg, and on broken ones.

python3 api/tests/inspect.py [folder with real films and music to compare with ffprobe]
"""
import json, os, random, shutil, subprocess, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
RUN = os.path.join(HERE, "..", "..", "target", "release", "examples", "inspect")


def ask(*paths):
    r = subprocess.run([RUN, *paths], capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-500:]
    return [json.loads(l) for l in r.stdout.splitlines()]


def make(out, *args):
    subprocess.run(["ffmpeg", "-v", "error", "-y", *args, out], check=True)


def made(d):
    p = lambda n: os.path.join(d, n)
    with open(p("a.srt"), "w") as f:
        f.write("1\n00:00:00,000 --> 00:00:01,000\nhello\n")
    pic = lambda size, rate="24000/1001": ["-f", "lavfi", "-t", "90", "-i", "color=size=%s:rate=%s" % (size, rate)]
    tone = ["-f", "lavfi", "-t", "90", "-i", "anullsrc=r=48000:cl=5.1", "-f", "lavfi", "-t", "90", "-i", "anullsrc=r=48000:cl=stereo"]
    quick = ["-preset", "ultrafast"]
    make(p("Film.2024.mkv"), *pic("1920x800"), *tone, "-i", p("a.srt"), "-map", "0", "-map", "1", "-map", "2", "-map", "3", "-map", "3", "-c:v", "libx264", *quick, "-c:a:0", "eac3", "-c:a:1", "aac", "-c:s", "srt",
         "-metadata:s:a:0", "language=rus", "-metadata:s:a:0", "title=Dub", "-metadata:s:a:1", "language=eng", "-metadata:s:s:0", "language=rus", "-disposition:s:0", "forced", "-metadata:s:s:1", "language=eng", "-disposition:s:1", "hearing_impaired")
    f = ask(p("Film.2024.mkv"))[0]["fields"]
    assert f == {"kind": "movie", "title": "Film", "year": 2024, "container": "mkv", "res": "1080p", "vcodec": "h264", "bitdepth": 8, "fps": "23.976", "duration": 2,
                 "audio": [{"lang": "ru", "title": "Dub", "codec": "eac3", "channels": "5.1"}, {"lang": "en", "codec": "aac", "channels": "2.0"}],
                 "subs": [{"lang": "ru", "place": "inside", "format": "srt", "type": "forced"}, {"lang": "en", "place": "inside", "format": "srt", "type": "sdh"}]}, f
    make(p("hdr.mkv"), *pic("3840x2160", "25"), "-t", "3", "-c:v", "libx265", *quick, "-x265-params", "log-level=none", "-pix_fmt", "yuv420p10le", "-color_primaries", "bt2020", "-color_trc", "smpte2084", "-colorspace", "bt2020nc")
    f = ask(p("hdr.mkv"))[0]["fields"]
    # many builds of x265 know 8 bits only
    deep = "10le" in subprocess.run(["ffprobe", "-v", "error", "-show_entries", "stream=pix_fmt", p("hdr.mkv")], capture_output=True, text=True).stdout
    assert (f["res"], f["vcodec"], f["bitdepth"], f["hdr"], f["fps"]) == ("2160p", "hevc", 10 if deep else 8, ["hdr10"], 25), f
    make(p("deep.mkv"), *pic("640x480", "25"), "-t", "1", "-c:v", "libx264", *quick, "-pix_fmt", "yuv420p10le")
    f = ask(p("deep.mkv"))[0]["fields"]
    assert (f["res"], f["bitdepth"]) == ("480p", 10), f
    for name, more in (("end.mp4", []), ("front.mp4", ["-movflags", "+faststart"])):
        make(p(name), *pic("1280x720", "30"), *tone, "-i", p("a.srt"), "-map", "0", "-map", "1", "-map", "3", "-c:v", "libx265", *quick, "-x265-params", "log-level=none", "-c:a", "ac3", "-c:s", "mov_text", "-metadata:s:a:0", "language=rus", *more)
        f = ask(p(name))[0]["fields"]
        assert (f["res"], f["vcodec"], f["bitdepth"], f["fps"], f["duration"], f["container"]) == ("720p", "hevc", 8, 30, 2, "mp4") and f["audio"] == [{"lang": "ru", "codec": "ac3", "channels": "5.1"}] and f["subs"][0]["place"] == "inside", f
    a = p("Album")
    os.mkdir(a)
    for i in (1, 2):
        make(os.path.join(a, "%02d.flac" % i), "-f", "lavfi", "-t", "3", "-i", "anullsrc=r=96000", "-sample_fmt", "s32", "-bits_per_raw_sample", "24", "-metadata", "artist=Группа", "-metadata", "album=Диск", "-metadata", "title=Песня %d" % i, "-metadata", "date=1999-05-01", "-metadata", "track=%d/2" % i)
    f = ask(a)[0]["fields"]
    assert f == {"kind": "music", "format": ["flac"], "title": "Диск", "artist": ["Группа"], "year": 1999, "bits": 24, "khz": 96, "tracks": [{"no": i, "title": "Песня %d" % i, "duration": 3} for i in (1, 2)]}, f
    for name, rate, want in (("cbr.mp3", ["-b:a", "320k"], 320), ("vbr.mp3", ["-q:a", "2"], "vbr")):
        make(p(name), "-f", "lavfi", "-t", "10", "-i", "anoisesrc=r=44100", *rate, "-metadata", "artist=Björk", "-metadata", "title=Ý", "-metadata", "album=Disc")
        f = ask(p(name))[0]["fields"]
        assert (f["kbps"], f["artist"], f["tracks"][0]["title"], f["tracks"][0]["duration"]) == (want, ["Björk"], "Ý", 10), f
    print("PASS files of ffmpeg")
    r = random.Random(1)
    for n in ("Film.2024.mkv", "front.mp4", "Album/01.flac", "vbr.mp3"):
        whole = open(p(n), "rb").read()
        ext = os.path.splitext(n)[1]
        bad = []
        for i in range(250):
            b = bytearray(whole[:200_000] if i % 2 else whole[: r.randrange(1, min(len(whole), 200_000))])
            for _ in range(r.randrange(1, 12)):
                b[r.randrange(min(len(b), 3000))] = r.choice((0, 1, 0x7F, 0x80, 0xFF, r.randrange(256)))
            bad.append(p("bad%d%s" % (i, ext)))
            open(bad[-1], "wb").write(b)
        assert len(ask(*bad)) == 250
        for b in bad:
            os.remove(b)
    print("PASS 1000 broken files")


def real(d):
    paths = [os.path.join(r, f) for r, _, fs in os.walk(d) for f in fs if f.lower().endswith((".mkv", ".mp4", ".m4v", ".flac"))][:300]
    names = {"subrip": "srt", "hdmv_pgs_subtitle": "pgs", "dvd_subtitle": "vobsub", "mpeg2video": "mpeg2"}
    good = seen = 0
    for p in paths:
        j = json.loads(subprocess.run(["ffprobe", "-v", "error", "-of", "json", "-show_streams", p], capture_output=True, text=True).stdout or "{}").get("streams")
        if not j:
            continue
        seen += 1
        f = ask(p)[0].get("fields", {})
        kinds = lambda k: [s for s in j if s["codec_type"] == k and not s.get("disposition", {}).get("attached_pic")]
        diff = []
        if p.lower().endswith(".flac"):
            s = kinds("audio")[0]
            if f.get("bits") != int(s.get("bits_per_raw_sample", 0)) or f.get("khz") != int(s["sample_rate"]) // 1000:
                diff.append("depth")
        else:
            if [names.get(s["codec_name"], s["codec_name"]) for s in kinds("video")[:1]] != [f.get("vcodec")]:
                diff.append("vcodec")
            if kinds("video") and f.get("bitdepth") not in (None, 10 if "10" in kinds("video")[0].get("pix_fmt", "") else 8):
                diff.append("bitdepth")
            if len(kinds("audio")) != len(f.get("audio", [])):
                diff.append("audio")
            if len(kinds("subtitle")) != len([s for s in f.get("subs", []) if s["place"] == "inside"]):
                diff.append("subs")
        good += not diff
        if diff:
            print("  differs:", ",".join(diff), [s["codec_name"] for s in j][:8])
    print("real files: %d of %d as ffprobe says" % (good, seen))


d = tempfile.mkdtemp(prefix="bdx-inspect-")
try:
    made(d)
    if len(sys.argv) > 1:
        real(sys.argv[1])
finally:
    shutil.rmtree(d, ignore_errors=True)
