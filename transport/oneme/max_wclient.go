package oneme

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pierrec/lz4/v4"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	WS_HOST     = "wss://api.oneme.ru/websocket"
	RPC_VERSION = 11
	USER_AGENT  = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36"
)

func init() {
	// Media/signaling sockets may use permessage-deflate.
	websocket.DefaultDialer.EnableCompression = true
	// MAX/OneMe encodes BigInt values as a msgpack extension with id 1.
	msgpack.RegisterExtDecoder(1, int64(0), func(dec *msgpack.Decoder, v reflect.Value, extLen int) error {
		buf := make([]byte, extLen)
		if err := dec.ReadFull(buf); err != nil {
			return err
		}
		n, err := msgpack.NewDecoder(bytes.NewReader(buf)).DecodeInt64()
		if err != nil {
			return err
		}
		v.SetInt(n)
		return nil
	})
}

func NewMaxClient() *MaxClient {
	return &MaxClient{
		deviceID:      genUUID(),
		keepaliveStop: make(chan struct{}),
	}
}

func (c *MaxClient) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	header := http.Header{}
	header.Set("Origin", "https://web.max.ru")
	header.Set("User-Agent", USER_AGENT)
	conn, _, err := websocket.DefaultDialer.Dial(WS_HOST, header)
	if err != nil {
		return err
	}
	c.conn = conn
	go c.readLoop()
	fmt.Println("[MAX] Connected")
	return nil
}

func (c *MaxClient) SetEventCallback(cb func(MaxPacket)) { c.onEvent = cb }

func (c *MaxClient) readLoop() {
	defer func() {
		if r := recover(); r != nil {
			logError("recovered in MaxClient.readLoop: %v", r)
		}
	}()
	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		packet, err := decodeFrame(message)
		if err != nil {
			logError("[MAX] decode error: %v", err)
			continue
		}
		if packet.Cmd == 1 || packet.Cmd == 3 {
			if ch, ok := c.pending.LoadAndDelete(int64(packet.Seq)); ok {
				ch.(chan MaxPacket) <- packet
				continue
			}
		}
		if packet.Cmd == 0 {
			c.ackEvent(packet)
		}
		if c.onEvent != nil {
			c.onEvent(packet)
		}
	}
}

func (c *MaxClient) ackEvent(p MaxPacket) {
	var payload interface{}
	switch p.Opcode {
	case 1:
		// ping/keepalive: ack with no payload
		payload = nil
	case 128, 137:
		var m map[string]interface{}
		_ = json.Unmarshal(p.Payload, &m)
		ack := map[string]interface{}{}
		if p.Opcode == 137 {
			if id, ok := m["callerId"].(float64); ok {
				ack["callerId"] = int64(id)
			} else if id, ok := m["callerId"].(int64); ok {
				ack["callerId"] = id
			}
			if cid, ok := m["conversationId"]; ok {
				ack["conversationId"] = cid
			}
		} else {
			if cid, ok := m["chatId"]; ok {
				ack["chatId"] = cid
			}
			if msg, ok := m["message"].(map[string]interface{}); ok {
				if mid, ok := msg["id"]; ok {
					ack["messageId"] = mid
				}
			}
		}
		payload = ack
	default:
		return
	}
	if err := c.writePacket(1, int16(p.Seq), int16(p.Opcode), payload); err != nil {
		logError("[MAX] ack opcode %d failed: %v", p.Opcode, err)
	}
}

func (c *MaxClient) invoke(opcode int, payload map[string]interface{}) (*MaxPacket, error) {
	seq := c.seq.Add(1)
	ch := make(chan MaxPacket, 1)
	c.pending.Store(seq, ch)
	defer c.pending.Delete(seq)
	if err := c.writePacket(0, int16(seq), int16(opcode), payload); err != nil {
		return nil, err
	}
	select {
	case resp := <-ch:
		if resp.Cmd == 3 {
			return nil, fmt.Errorf("max: command error: %s", string(resp.Payload))
		}
		return &resp, nil
	case <-time.After(30 * time.Second):
		return nil, fmt.Errorf("timeout")
	}
}

func (c *MaxClient) writePacket(cmd byte, seq int16, opcode int16, payload interface{}) error {
	frame, err := encodeFrame(cmd, seq, opcode, payload)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return fmt.Errorf("max: not connected")
	}
	return c.conn.WriteMessage(websocket.BinaryMessage, frame)
}

// encodeFrame builds the 10-byte header + msgpack payload used by the current
// MAX/OneMe WebSocket protocol (proto version 10).
func encodeFrame(cmd byte, seq int16, opcode int16, payload interface{}) ([]byte, error) {
	var body []byte
	if payload != nil {
		var err error
		body, err = msgpack.Marshal(payload)
		if err != nil {
			return nil, err
		}
	}
	buf := make([]byte, 10+len(body))
	buf[0] = 10
	buf[1] = cmd
	binary.BigEndian.PutUint16(buf[2:4], uint16(seq))
	binary.BigEndian.PutUint16(buf[4:6], uint16(opcode))
	buf[6] = 0
	buf[7] = byte(len(body) >> 16)
	buf[8] = byte(len(body) >> 8)
	buf[9] = byte(len(body))
	copy(buf[10:], body)
	return buf, nil
}

func decodeFrame(data []byte) (MaxPacket, error) {
	var p MaxPacket
	if len(data) < 10 {
		return p, fmt.Errorf("short frame (%d bytes)", len(data))
	}
	p.Ver = int(data[0])
	p.Cmd = int(data[1])
	p.Seq = int(int16(binary.BigEndian.Uint16(data[2:4])))
	p.Opcode = int(int16(binary.BigEndian.Uint16(data[4:6])))
	compr := int(data[6])
	n := int(data[7])<<16 | int(data[8])<<8 | int(data[9])
	if n <= 0 {
		return p, nil
	}
	if 10+n > len(data) {
		return p, fmt.Errorf("bad payload len %d > %d", n, len(data)-10)
	}
	body := data[10 : 10+n]
	if compr > 0 {
		dst := make([]byte, compr*n)
		nn, err := lz4.UncompressBlock(body, dst)
		if err != nil {
			return p, fmt.Errorf("lz4: %w", err)
		}
		body = dst[:nn]
	}
	dec := msgpack.NewDecoder(bytes.NewReader(body))
	dec.SetMapDecoder(func(d *msgpack.Decoder) (interface{}, error) {
		return d.DecodeUntypedMap()
	})
	var v interface{}
	if err := dec.Decode(&v); err != nil {
		return p, fmt.Errorf("msgpack: %w", err)
	}
	v = normalizeValue(v)
	raw, err := json.Marshal(v)
	if err != nil {
		return p, err
	}
	p.Payload = raw
	return p, nil
}

func normalizeValue(v interface{}) interface{} {
	switch x := v.(type) {
	case map[interface{}]interface{}:
		m := make(map[string]interface{}, len(x))
		for k, val := range x {
			m[fmt.Sprint(k)] = normalizeValue(val)
		}
		return m
	case map[string]interface{}:
		m := make(map[string]interface{}, len(x))
		for k, val := range x {
			m[k] = normalizeValue(val)
		}
		return m
	case []interface{}:
		for i := range x {
			x[i] = normalizeValue(x[i])
		}
		return x
	default:
		return v
	}
}

func (c *MaxClient) LoginByToken(token string) error {
	if _, err := c.invoke(6, map[string]interface{}{
		"userAgent": map[string]interface{}{
			"deviceType": "WEB", "pushDeviceType": "WEBPUSH", "locale": "ru_RU", "deviceLocale": "ru",
			"osVersion": "macOS", "deviceName": "Chrome", "headerUserAgent": USER_AGENT, "isPwa": false,
			"appVersion": "26.12.10", "screen": "1470x956 2.0x", "timezone": "Europe/Moscow",
		},
		"deviceId":        c.deviceID,
		"clientSessionId": time.Now().UnixMilli(),
	}); err != nil {
		return err
	}
	resp, err := c.invoke(19, map[string]interface{}{
		"token": token, "chatsCount": 15, "interactive": true,
		"chatsSync": 0, "contactsSync": 0, "presenceSync": -1, "draftsSync": -1,
	})
	if err != nil {
		return err
	}
	var payload map[string]interface{}
	json.Unmarshal(resp.Payload, &payload)
	if err, ok := payload["error"]; ok {
		return fmt.Errorf("login failed: %v", err)
	}
	c.loggedIn = true
	go c.keepalive()
	users := c.getUserMap(resp)
	fmt.Println("\n=== CONTACTS ===")
	for id, u := range users {
		fmt.Printf("  ID: %d | %s %s | Phone: %d\n", id, u.FirstName, u.LastName, u.Phone)
	}
	fmt.Println()
	return nil
}

func (c *MaxClient) getUserMap(resp *MaxPacket) map[int64]UserInfo {
	userMap := make(map[int64]UserInfo)
	var payload map[string]interface{}
	if json.Unmarshal(resp.Payload, &payload) != nil {
		return userMap
	}
	if contacts, ok := payload["contacts"].([]interface{}); ok {
		for _, contact := range contacts {
			cm, ok := contact.(map[string]interface{})
			if !ok {
				continue
			}
			fid, ok := cm["id"].(float64)
			if !ok {
				continue
			}
			id := int64(fid)
			u := UserInfo{ID: id}
			if phone, ok := cm["phone"].(float64); ok {
				u.Phone = int64(phone)
			}
			if names, ok := cm["names"].([]interface{}); ok {
				for _, name := range names {
					n, ok := name.(map[string]interface{})
					if !ok {
						continue
					}
					if n["type"] == "ONEME" {
						if v, ok := n["firstName"].(string); ok {
							u.FirstName = v
						}
						if v, ok := n["lastName"].(string); ok {
							u.LastName = v
						}
						if v, ok := n["name"].(string); ok {
							u.FullName = v
						}
					}
				}
			}
			userMap[id] = u
		}
	}
	return userMap
}

func (c *MaxClient) keepalive() {
	defer func() {
		if r := recover(); r != nil {
			logError("recovered in MaxClient.keepalive: %v", r)
		}
	}()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		select {
		case <-c.keepaliveStop:
			return
		default:
			if c.loggedIn {
				c.invoke(1, map[string]interface{}{"interactive": false})
			}
		}
	}
}
