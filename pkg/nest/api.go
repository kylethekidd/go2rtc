package nest

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
)

// Log is set by internal/nest.Init() to the app logger so nest events land in
// go2rtc's log buffer (/api/log) instead of a bare stderr no one watches.
// Defaults to a no-op logger so pkg/nest stays usable standalone.
var Log = zerolog.Nop()

type API struct {
	Token     string
	ExpiresAt time.Time

	StreamProjectID string
	StreamDeviceID  string
	StreamExpiresAt time.Time

	// WebRTC
	StreamSessionID string

	// RTSP
	StreamToken          string
	StreamExtensionToken string

	key string // credentials cache key, used to refresh the OAuth token

	limiter *rateLimiter // shared per-credentials executeCommand budget

	// OnExtendGiveUp, if set, is called once when the extend-timer goroutine
	// permanently gives up on this session (repeated failures, or extension
	// proven ineffective). The client wires this to closing the producer
	// connection so go2rtc's stream-level reconnect fires immediately instead
	// of leaving a zombie session running until its media times out.
	OnExtendGiveUp func()

	extendTimer *time.Timer
	extendStop  chan struct{}
}

// Google's SDM API allows only 10 devices.executeCommand QPM per project, per
// user - and that budget is shared across EVERY camera on the same OAuth
// credentials. Each GenerateWebRtcStream/ExtendWebRtcStream is one
// executeCommand.
//
// v4 used a fixed >=7s spacing between calls. That kept the sustained rate
// safe but broke cold starts: a full-wall refresh fires 8-9 offers at once,
// the queue stretched past the webrtc card's ~15s retry timeout, retries
// re-queued behind their own abandoned predecessors (each still burning a
// slot), and the tail cameras never converged ("Loading..." forever).
//
// v5 replaces it with a sliding-window token bucket:
//   - bursts are allowed: up to rlMaxCalls in any rolling 60s window, granted
//     immediately - a 9-camera cold start completes in seconds, not minutes;
//   - background extends only get tokens while under rlExtendMax, always
//     leaving headroom for interactive GenerateWebRtcStream calls;
//   - a caller that would have to wait longer than its maxWait budget fails
//     fast instead of queueing, so abandoned browser offers no longer occupy
//     future capacity (the death-spiral fix).
const (
	rlWindow    = 60 * time.Second
	rlMaxCalls  = 9 // hard cap per window (Google allows 10; keep 1 in reserve)
	rlExtendMax = 7 // background extends leave 2 slots for interactive calls
)

var errRateSaturated = errors.New("nest: executeCommand budget saturated, try again shortly")

type rateLimiter struct {
	mu    sync.Mutex
	calls []time.Time // executeCommand timestamps within the last rlWindow
}

// acquire blocks until a token is available (at most maxWait), then records
// the call. interactive callers may use the full budget; background callers
// (session extends) are held to rlExtendMax so a burst of extends can never
// starve a user-visible stream start. Returns errRateSaturated when the wait
// would exceed maxWait - callers are expected to fail fast and let their own
// retry logic (browser card retry, extend timer) come back later.
func (r *rateLimiter) acquire(interactive bool, maxWait time.Duration) error {
	limit := rlExtendMax
	if interactive {
		limit = rlMaxCalls
	}
	deadline := time.Now().Add(maxWait)

	for {
		r.mu.Lock()
		now := time.Now()
		// Evict timestamps older than the window.
		keep := r.calls[:0]
		for _, t := range r.calls {
			if now.Sub(t) < rlWindow {
				keep = append(keep, t)
			}
		}
		r.calls = keep

		if len(r.calls) < limit {
			r.calls = append(r.calls, now)
			r.mu.Unlock()
			return nil
		}
		// Wait until enough old calls age out that we drop below our limit.
		wait := r.calls[len(r.calls)-limit].Add(rlWindow).Sub(now)
		r.mu.Unlock()

		if wait <= 0 {
			continue // raced; re-check immediately
		}
		if now.Add(wait).After(deadline) {
			return errRateSaturated
		}
		time.Sleep(wait)
	}
}

var limiters = map[string]*rateLimiter{}
var limitersMu sync.Mutex

func getLimiter(key string) *rateLimiter {
	limitersMu.Lock()
	defer limitersMu.Unlock()
	if r := limiters[key]; r != nil {
		return r
	}
	r := &rateLimiter{}
	limiters[key] = r
	return r
}

type Auth struct {
	AccessToken string
}

type DeviceInfo struct {
	Name      string
	DeviceID  string
	Protocols []string
}

var cache = map[string]*API{}
var cacheMu sync.Mutex

func NewAPI(clientID, clientSecret, refreshToken string) (*API, error) {
	cacheMu.Lock()
	defer cacheMu.Unlock()

	key := clientID + ":" + clientSecret + ":" + refreshToken
	now := time.Now()

	// The cache only stores the OAuth token. Each caller gets its own API
	// instance, because the Stream* fields hold per-stream session state -
	// multiple cameras sharing one instance overwrite each other's session
	// and only the last one gets extended.
	if api := cache[key]; api != nil && now.Before(api.ExpiresAt) {
		return &API{Token: api.Token, ExpiresAt: api.ExpiresAt, key: key, limiter: getLimiter(key)}, nil
	}

	data := url.Values{
		"grant_type":    []string{"refresh_token"},
		"client_id":     []string{clientID},
		"client_secret": []string{clientSecret},
		"refresh_token": []string{refreshToken},
	}

	client := &http.Client{Timeout: 10 * time.Second}
	res, err := client.PostForm("https://www.googleapis.com/oauth2/v4/token", data)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()

	if res.StatusCode != 200 {
		return nil, errors.New("nest: wrong status: " + res.Status)
	}

	var resv struct {
		AccessToken string        `json:"access_token"`
		ExpiresIn   time.Duration `json:"expires_in"`
		Scope       string        `json:"scope"`
		TokenType   string        `json:"token_type"`
	}

	if err = json.NewDecoder(res.Body).Decode(&resv); err != nil {
		return nil, err
	}

	api := &API{
		Token:     resv.AccessToken,
		ExpiresAt: now.Add(resv.ExpiresIn * time.Second),
	}

	cache[key] = api

	return &API{Token: api.Token, ExpiresAt: api.ExpiresAt, key: key, limiter: getLimiter(key)}, nil
}

func (a *API) GetDevices(projectID string) ([]DeviceInfo, error) {
	uri := "https://smartdevicemanagement.googleapis.com/v1/enterprises/" + projectID + "/devices"
	req, err := http.NewRequest("GET", uri, nil)
	if err != nil {
		return nil, err
	}

	req.Header.Set("Authorization", "Bearer "+a.Token)

	client := &http.Client{Timeout: 10 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()

	if res.StatusCode != 200 {
		return nil, errors.New("nest: wrong status: " + res.Status)
	}

	var resv struct {
		Devices []Device
	}

	if err = json.NewDecoder(res.Body).Decode(&resv); err != nil {
		return nil, err
	}

	devices := make([]DeviceInfo, 0, len(resv.Devices))

	for _, device := range resv.Devices {
		// only RTSP and WEB_RTC available (both supported)
		if len(device.Traits.SdmDevicesTraitsCameraLiveStream.SupportedProtocols) == 0 {
			continue
		}

		i := strings.LastIndexByte(device.Name, '/')
		if i <= 0 {
			continue
		}

		name := device.Traits.SdmDevicesTraitsInfo.CustomName
		// Devices configured through the Nest app use the container/room name as opposed to the customName trait
		if name == "" && len(device.ParentRelations) > 0 {
			name = device.ParentRelations[0].DisplayName
		}

		devices = append(devices, DeviceInfo{
			Name:      name,
			DeviceID:  device.Name[i+1:],
			Protocols: device.Traits.SdmDevicesTraitsCameraLiveStream.SupportedProtocols,
		})
	}

	return devices, nil
}

func (a *API) ExchangeSDP(projectID, deviceID, offer string) (string, error) {
	var reqv struct {
		Command string `json:"command"`
		Params  struct {
			Offer string `json:"offerSdp"`
		} `json:"params"`
	}
	reqv.Command = "sdm.devices.commands.CameraLiveStream.GenerateWebRtcStream"
	reqv.Params.Offer = offer

	b, err := json.Marshal(reqv)
	if err != nil {
		return "", err
	}

	uri := "https://smartdevicemanagement.googleapis.com/v1/enterprises/" +
		projectID + "/devices/" + deviceID + ":executeCommand"

	maxRetries := 3
	retryDelay := time.Second * 30

	for attempt := 0; attempt < maxRetries; attempt++ {
		req, err := http.NewRequest("POST", uri, bytes.NewReader(b))
		if err != nil {
			return "", err
		}

		req.Header.Set("Authorization", "Bearer "+a.Token)

		// Interactive path: may use the full budget, but fails fast if the
		// budget is saturated - the browser card's own retry comes back to a
		// shorter queue instead of stacking stale offers behind each other.
		if a.limiter != nil {
			if err := a.limiter.acquire(true, 15*time.Second); err != nil {
				return "", err
			}
		}

		client := &http.Client{Timeout: 10 * time.Second}
		res, err := client.Do(req)
		if err != nil {
			return "", err
		}

		// Handle 409 (Conflict), 429 (Too Many Requests), and 401 (Unauthorized)
		if res.StatusCode == 409 || res.StatusCode == 429 || res.StatusCode == 401 {
			res.Body.Close()
			if attempt < maxRetries-1 {
				// Get new token from Google
				if err := a.refreshToken(); err != nil {
					return "", err
				}
				time.Sleep(retryDelay)
				retryDelay *= 2 // exponential backoff
				continue
			}
		}

		defer res.Body.Close()

		if res.StatusCode != 200 {
			return "", errors.New("nest: wrong status: " + res.Status)
		}

		var resv struct {
			Results struct {
				Answer         string    `json:"answerSdp"`
				ExpiresAt      time.Time `json:"expiresAt"`
				MediaSessionID string    `json:"mediaSessionId"`
			} `json:"results"`
		}

		if err = json.NewDecoder(res.Body).Decode(&resv); err != nil {
			return "", err
		}

		a.StreamProjectID = projectID
		a.StreamDeviceID = deviceID
		a.StreamSessionID = resv.Results.MediaSessionID
		a.StreamExpiresAt = resv.Results.ExpiresAt

		return resv.Results.Answer, nil
	}

	return "", errors.New("nest: max retries exceeded")
}

func (a *API) refreshToken() error {
	if a.key == "" {
		return errors.New("nest: unable to find cached credentials")
	}

	// Parse credentials from the cache key
	parts := strings.SplitN(a.key, ":", 3)
	if len(parts) != 3 {
		return errors.New("nest: invalid cache key format")
	}
	clientID, clientSecret, refreshToken := parts[0], parts[1], parts[2]

	// Get new API instance which will refresh the token
	newAPI, err := NewAPI(clientID, clientSecret, refreshToken)
	if err != nil {
		return err
	}

	// Update current API with new token
	a.Token = newAPI.Token
	a.ExpiresAt = newAPI.ExpiresAt
	return nil
}

func (a *API) ExtendStream() error {
	var reqv struct {
		Command string `json:"command"`
		Params  struct {
			MediaSessionID       string `json:"mediaSessionId,omitempty"`
			StreamExtensionToken string `json:"streamExtensionToken,omitempty"`
		} `json:"params"`
	}

	if a.StreamToken != "" {
		// RTSP
		reqv.Command = "sdm.devices.commands.CameraLiveStream.ExtendRtspStream"
		reqv.Params.StreamExtensionToken = a.StreamExtensionToken
	} else {
		// WebRTC
		reqv.Command = "sdm.devices.commands.CameraLiveStream.ExtendWebRtcStream"
		reqv.Params.MediaSessionID = a.StreamSessionID
	}

	b, err := json.Marshal(reqv)
	if err != nil {
		return err
	}

	uri := "https://smartdevicemanagement.googleapis.com/v1/enterprises/" +
		a.StreamProjectID + "/devices/" + a.StreamDeviceID + ":executeCommand"
	req, err := http.NewRequest("POST", uri, bytes.NewReader(b))
	if err != nil {
		return err
	}

	req.Header.Set("Authorization", "Bearer "+a.Token)

	// Background path: held to rlExtendMax so extends can never starve an
	// interactive stream start. The extend timer fires 90s before expiry, so
	// a 45s budget still leaves time for the capped retries afterwards.
	if a.limiter != nil {
		if err := a.limiter.acquire(false, 45*time.Second); err != nil {
			return err
		}
	}

	client := &http.Client{Timeout: 10 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	if res.StatusCode != 200 {
		return errors.New("nest: wrong status: " + res.Status)
	}

	var resv struct {
		Results struct {
			ExpiresAt            time.Time `json:"expiresAt"`
			MediaSessionID       string    `json:"mediaSessionId"`
			StreamExtensionToken string    `json:"streamExtensionToken"`
			StreamToken          string    `json:"streamToken"`
		} `json:"results"`
	}

	if err = json.NewDecoder(res.Body).Decode(&resv); err != nil {
		return err
	}

	prevExpiresAt := a.StreamExpiresAt

	a.StreamSessionID = resv.Results.MediaSessionID
	a.StreamExpiresAt = resv.Results.ExpiresAt
	a.StreamExtensionToken = resv.Results.StreamExtensionToken
	a.StreamToken = resv.Results.StreamToken

	// Extend "succeeded" but the session expiry didn't move forward. Seen on
	// battery-powered Nest cameras, where Google documents that WebRTC streams
	// cannot be extended. Without this check the timer would re-arm on the
	// unchanged (imminent) expiry and spin extends back-to-back until the
	// session dies anyway.
	if !resv.Results.ExpiresAt.After(prevExpiresAt) {
		return errExtendNotEffective
	}

	return nil
}

// errExtendNotEffective means the ExtendStream call returned 200 but the
// session expiry did not advance - extension is not actually supported for
// this device (typical for battery-powered cameras). Not retryable.
var errExtendNotEffective = errors.New("nest: extend accepted but session expiry did not advance (extension unsupported for this device?)")

func (a *API) GenerateRtspStream(projectID, deviceID string) (string, error) {
	var reqv struct {
		Command string   `json:"command"`
		Params  struct{} `json:"params"`
	}
	reqv.Command = "sdm.devices.commands.CameraLiveStream.GenerateRtspStream"

	b, err := json.Marshal(reqv)
	if err != nil {
		return "", err
	}

	uri := "https://smartdevicemanagement.googleapis.com/v1/enterprises/" +
		projectID + "/devices/" + deviceID + ":executeCommand"
	req, err := http.NewRequest("POST", uri, bytes.NewReader(b))
	if err != nil {
		return "", err
	}

	req.Header.Set("Authorization", "Bearer "+a.Token)

	// Interactive path (stream start), same budget rules as ExchangeSDP.
	if a.limiter != nil {
		if err := a.limiter.acquire(true, 15*time.Second); err != nil {
			return "", err
		}
	}

	client := &http.Client{Timeout: 10 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return "", err
	}

	if res.StatusCode != 200 {
		return "", errors.New("nest: wrong status: " + res.Status)
	}

	var resv struct {
		Results struct {
			StreamURLs           map[string]string `json:"streamUrls"`
			StreamExtensionToken string            `json:"streamExtensionToken"`
			StreamToken          string            `json:"streamToken"`
			ExpiresAt            time.Time         `json:"expiresAt"`
		} `json:"results"`
	}

	if err = json.NewDecoder(res.Body).Decode(&resv); err != nil {
		return "", err
	}

	if _, ok := resv.Results.StreamURLs["rtspUrl"]; !ok {
		return "", errors.New("nest: failed to generate rtsp url")
	}

	a.StreamProjectID = projectID
	a.StreamDeviceID = deviceID
	a.StreamToken = resv.Results.StreamToken
	a.StreamExtensionToken = resv.Results.StreamExtensionToken
	a.StreamExpiresAt = resv.Results.ExpiresAt

	return resv.Results.StreamURLs["rtspUrl"], nil
}

func (a *API) StopRTSPStream() error {
	if a.StreamProjectID == "" || a.StreamDeviceID == "" {
		return errors.New("nest: tried to stop rtsp stream without a project or device ID")
	}

	var reqv struct {
		Command string `json:"command"`
		Params  struct {
			StreamExtensionToken string `json:"streamExtensionToken"`
		} `json:"params"`
	}
	reqv.Command = "sdm.devices.commands.CameraLiveStream.StopRtspStream"
	reqv.Params.StreamExtensionToken = a.StreamExtensionToken

	b, err := json.Marshal(reqv)
	if err != nil {
		return err
	}

	uri := "https://smartdevicemanagement.googleapis.com/v1/enterprises/" +
		a.StreamProjectID + "/devices/" + a.StreamDeviceID + ":executeCommand"
	req, err := http.NewRequest("POST", uri, bytes.NewReader(b))
	if err != nil {
		return err
	}

	req.Header.Set("Authorization", "Bearer "+a.Token)

	// Background cleanup call - lowest urgency, short budget.
	if a.limiter != nil {
		if err := a.limiter.acquire(false, 10*time.Second); err != nil {
			return err
		}
	}

	client := &http.Client{Timeout: 10 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return err
	}

	if res.StatusCode != 200 {
		return errors.New("nest: wrong status: " + res.Status)
	}

	a.StreamProjectID = ""
	a.StreamDeviceID = ""
	a.StreamExtensionToken = ""
	a.StreamToken = ""

	return nil
}

type Device struct {
	Name string `json:"name"`
	Type string `json:"type"`
	//Assignee string `json:"assignee"`
	Traits struct {
		SdmDevicesTraitsInfo struct {
			CustomName string `json:"customName"`
		} `json:"sdm.devices.traits.Info"`
		SdmDevicesTraitsCameraLiveStream struct {
			VideoCodecs        []string `json:"videoCodecs"`
			AudioCodecs        []string `json:"audioCodecs"`
			SupportedProtocols []string `json:"supportedProtocols"`
		} `json:"sdm.devices.traits.CameraLiveStream"`
		//SdmDevicesTraitsCameraImage struct {
		//	MaxImageResolution struct {
		//		Width  int `json:"width"`
		//		Height int `json:"height"`
		//	} `json:"maxImageResolution"`
		//} `json:"sdm.devices.traits.CameraImage"`
		//SdmDevicesTraitsCameraPerson struct {
		//} `json:"sdm.devices.traits.CameraPerson"`
		//SdmDevicesTraitsCameraMotion struct {
		//} `json:"sdm.devices.traits.CameraMotion"`
		//SdmDevicesTraitsDoorbellChime struct {
		//} `json:"sdm.devices.traits.DoorbellChime"`
		//SdmDevicesTraitsCameraClipPreview struct {
		//} `json:"sdm.devices.traits.CameraClipPreview"`
	} `json:"traits"`
	ParentRelations []struct {
		Parent      string `json:"parent"`
		DisplayName string `json:"displayName"`
	} `json:"parentRelations"`
}

// extendMargin is how far before a session's expiry the extend call is
// scheduled. It must exceed the worst-case pacer queue delay so a burst of
// simultaneous extends can't push any single call past its session expiry.
const extendMargin = 90 * time.Second

func (a *API) StartExtendStreamTimer() {
	if a.extendTimer != nil {
		return
	}

	// Google expires sessions after ~5 minutes; each successful extension
	// returns a new expiresAt, so keep extending until the stream stops.
	// The margin is 90s (not 60s) so that even when all cameras extend at once
	// and the executeCommand pacer queues this call up to ~56s, it still lands
	// before the session actually expires.
	timer := time.NewTimer(time.Until(a.StreamExpiresAt) - extendMargin)
	stop := make(chan struct{})
	a.extendTimer = timer
	a.extendStop = stop

	giveUp := func(reason string, err error) {
		Log.Warn().Err(err).Str("device", a.StreamDeviceID).Msgf("[nest] %s - closing session so reconnect can take over", reason)
		if cb := a.OnExtendGiveUp; cb != nil {
			cb()
		}
	}

	go func() {
		const retryDelay = 30 * time.Second
		const maxConsecutiveFailures = 5
		failures := 0
		for {
			select {
			case <-timer.C:
				// The OAuth token lives ~1 hour, sessions can live longer
				if time.Now().After(a.ExpiresAt.Add(-30 * time.Second)) {
					if err := a.refreshToken(); err != nil {
						failures++
						if failures >= maxConsecutiveFailures {
							giveUp("token refresh failed repeatedly", err)
							return
						}
						Log.Warn().Err(err).Str("device", a.StreamDeviceID).Msgf("[nest] token refresh failed (%d/%d), retry in %s", failures, maxConsecutiveFailures, retryDelay)
						timer.Reset(retryDelay)
						continue
					}
				}
				if err := a.ExtendStream(); err != nil {
					if errors.Is(err, errExtendNotEffective) {
						// Extension is not supported for this device (battery
						// camera). Not retryable - stop extending quietly and
						// let the session run out its natural ~5min lifetime;
						// the stream-level reconnect will start a fresh one.
						Log.Info().Str("device", a.StreamDeviceID).Msg("[nest] session extension not supported for this device, will renegotiate at expiry")
						return
					}
					failures++
					if failures >= maxConsecutiveFailures {
						giveUp("stream extend failed repeatedly", err)
						return
					}
					Log.Warn().Err(err).Str("device", a.StreamDeviceID).Msgf("[nest] stream extend failed (%d/%d), retry in %s", failures, maxConsecutiveFailures, retryDelay)
					timer.Reset(retryDelay)
					continue
				}
				// Success: reset failure counter and schedule the next extension
				// near the new session expiry.
				failures = 0
				timer.Reset(time.Until(a.StreamExpiresAt) - extendMargin)
			case <-stop:
				return
			}
		}
	}()
}

func (a *API) StopExtendStreamTimer() {
	if a.extendTimer != nil {
		a.extendTimer.Stop()
		a.extendTimer = nil
	}
	if a.extendStop != nil {
		close(a.extendStop)
		a.extendStop = nil
	}
}
