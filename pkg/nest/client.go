package nest

import (
	"errors"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/rtsp"
	"github.com/AlexxIT/go2rtc/pkg/webrtc"
	pion "github.com/pion/webrtc/v4"
)

type WebRTCClient struct {
	conn *webrtc.Conn
	api  *API

	healthStop chan struct{}
	healthOnce sync.Once
}

// Producer-side video health watchdog. Field data (2026-07-17) showed two
// stall modes no other layer can see or fix:
//   - "audio-only zombie": the video track from Nest dies mid-session while
//     audio keeps flowing, so total bytes_recv still grows, session extends
//     keep succeeding, and the stream looks healthy to everything watching
//     aggregate bytes (observed: 6 hours of 4.3KB/s audio-only on one camera,
//     then again on living_room the next day);
//   - full producer stall with the connection still nominally up.
// The browser-side watchdog can't fix these (replacing the <video> element
// reconnects to the SAME dead producer). This loop samples the VIDEO
// receiver's byte counter; if it stops advancing for videoStallTimeout while
// the connection is supposed to be live, we close the peer connection, which
// makes go2rtc's stream-level reconnect establish a fresh Nest session.
const (
	videoHealthInterval = 15 * time.Second
	videoStallTimeout   = 45 * time.Second
)

func (c *WebRTCClient) videoHealthLoop() {
	var lastBytes int
	var lastChange time.Time // zero until we've seen the first video byte

	ticker := time.NewTicker(videoHealthInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.healthStop:
			return
		case <-ticker.C:
			var videoBytes int
			var haveVideo bool
			for _, r := range c.conn.Receivers {
				if r != nil && r.Codec != nil && r.Codec.IsVideo() {
					videoBytes += r.Bytes
					haveVideo = true
				}
			}
			// No video receiver yet (no consumer attached) - nothing to judge.
			if !haveVideo {
				lastChange = time.Time{}
				continue
			}
			now := time.Now()
			if videoBytes != lastBytes {
				lastBytes = videoBytes
				lastChange = now
				continue
			}
			if lastChange.IsZero() {
				// Receiver exists but no bytes have ever arrived; start the
				// stall clock from first observation.
				lastChange = now
				continue
			}
			if now.Sub(lastChange) >= videoStallTimeout {
				Log.Warn().Str("device", c.api.StreamDeviceID).Msgf("[nest] video track stalled for %s (audio may still flow) - closing session to force reconnect", now.Sub(lastChange).Round(time.Second))
				_ = c.conn.Close()
				return
			}
		}
	}
}

type RTSPClient struct {
	conn *rtsp.Conn
	api  *API
}

func Dial(rawURL string) (core.Producer, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}

	query := u.Query()
	cliendID := query.Get("client_id")
	cliendSecret := query.Get("client_secret")
	refreshToken := query.Get("refresh_token")
	projectID := query.Get("project_id")
	deviceID := query.Get("device_id")

	if cliendID == "" || cliendSecret == "" || refreshToken == "" || projectID == "" || deviceID == "" {
		return nil, errors.New("nest: wrong query")
	}

	// v7: single attempt, fail fast. This runs inside stream.AddConsumer —
	// i.e. inside the viewer's own WebRTC offer request. The old 3-attempt
	// loop with 30s/60s sleeps blocked that request for up to minutes,
	// serialized every other layer's recovery, and fought the token bucket's
	// own pacing. Retry belongs to the layers that already own it: the
	// stream producer's reconnect ladder (1s..60s), the browser card's
	// reconnect, and the dashboard watchdog.
	nestAPI, err := NewAPI(cliendID, cliendSecret, refreshToken)
	if err != nil {
		Log.Warn().Err(err).Str("device", deviceID).Msg("[nest] auth failed on stream start")
		return nil, err
	}

	protocols := strings.Split(query.Get("protocols"), ",")
	if len(protocols) > 0 && protocols[0] == "RTSP" {
		return rtspConn(nestAPI, rawURL, projectID, deviceID)
	}

	// Default to WEB_RTC for backwards compataiility
	return rtcConn(nestAPI, rawURL, projectID, deviceID)
}

func (c *WebRTCClient) GetMedias() []*core.Media {
	return c.conn.GetMedias()
}

func (c *WebRTCClient) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	return c.conn.GetTrack(media, codec)
}

func (c *WebRTCClient) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	return c.conn.AddTrack(media, codec, track)
}

func (c *WebRTCClient) Start() error {
	c.api.StartExtendStreamTimer()
	c.healthOnce.Do(func() {
		c.healthStop = make(chan struct{})
		go c.videoHealthLoop()
	})
	return c.conn.Start()
}

func (c *WebRTCClient) Stop() error {
	c.api.StopExtendStreamTimer()
	if c.healthStop != nil {
		select {
		case <-c.healthStop:
			// already closed
		default:
			close(c.healthStop)
		}
	}
	return c.conn.Stop()
}

func (c *WebRTCClient) MarshalJSON() ([]byte, error) {
	return c.conn.MarshalJSON()
}

func rtcConn(nestAPI *API, rawURL, projectID, deviceID string) (*WebRTCClient, error) {
	// v7: single attempt, fail fast, fail LOUD. See Dial() — the old retry
	// loop slept 30s/60s inside the viewer's offer request. A failure here
	// (budget saturated, Google 400, network) now surfaces immediately to
	// the caller, gets a visible WARN in /api/log (previously these were
	// Trace-level and invisible — every "silent" stream failure of the past
	// two days), and the existing retry ladders take it from there.
	rtcAPI, err := webrtc.NewAPI()
	if err != nil {
		return nil, err
	}

	conf := pion.Configuration{}
	pc, err := rtcAPI.NewPeerConnection(conf)
	if err != nil {
		return nil, err
	}

	conn := webrtc.NewConn(pc)
	conn.FormatName = "nest/webrtc"
	conn.Mode = core.ModeActiveProducer
	conn.Protocol = "http"
	conn.URL = rawURL

	// https://developers.google.com/nest/device-access/traits/device/camera-live-stream#generatewebrtcstream-request-fields
	medias := []*core.Media{
		{Kind: core.KindAudio, Direction: core.DirectionRecvonly},
		{Kind: core.KindVideo, Direction: core.DirectionRecvonly},
		{Kind: "app"}, // important for Nest
	}

	// 3. Create offer with candidates
	offer, err := conn.CreateCompleteOffer(medias)
	if err != nil {
		return nil, err
	}

	// 4. Exchange SDP via Hass
	answer, err := nestAPI.ExchangeSDP(projectID, deviceID, offer)
	if err != nil {
		Log.Warn().Err(err).Str("device", deviceID).Msg("[nest] stream start failed (GenerateWebRtcStream)")
		_ = pc.Close()
		return nil, err
	}

	// 5. Set answer with remote medias
	if err = conn.SetAnswer(answer); err != nil {
		Log.Warn().Err(err).Str("device", deviceID).Msg("[nest] stream start failed (SetAnswer)")
		_ = pc.Close()
		return nil, err
	}

	// When session keep-alive permanently fails, close the peer connection
	// immediately so the producer worker reconnects right away, instead of
	// leaving a zombie session until the media path times out on its own.
	nestAPI.OnExtendGiveUp = func() { _ = conn.Close() }

	return &WebRTCClient{conn: conn, api: nestAPI}, nil
}

func rtspConn(nestAPI *API, rawURL, projectID, deviceID string) (*RTSPClient, error) {
	rtspURL, err := nestAPI.GenerateRtspStream(projectID, deviceID)
	if err != nil {
		return nil, err
	}

	rtspClient := rtsp.NewClient(rtspURL)
	if err := rtspClient.Dial(); err != nil {
		return nil, err
	}
	if err := rtspClient.Describe(); err != nil {
		return nil, err
	}

	return &RTSPClient{conn: rtspClient, api: nestAPI}, nil
}

func (c *RTSPClient) GetMedias() []*core.Media {
	result := c.conn.GetMedias()
	return result
}

func (c *RTSPClient) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	return c.conn.GetTrack(media, codec)
}

func (c *RTSPClient) Start() error {
	c.api.StartExtendStreamTimer()
	return c.conn.Start()
}

func (c *RTSPClient) Stop() error {
	c.api.StopRTSPStream()
	c.api.StopExtendStreamTimer()
	return c.conn.Stop()
}

func (c *RTSPClient) MarshalJSON() ([]byte, error) {
	return c.conn.MarshalJSON()
}
