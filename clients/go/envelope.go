// 本文件负责客户端组帧与帧编解码：单帧/分片编码、按 wire 解码。

package wsclient

import (
	"fmt"

	"mircoServer/pkg/ws/protocol"

	"github.com/gorilla/websocket"
)

// outFrame 待写出的整帧。
type outFrame struct {
	messageType int
	data        []byte
}

// encodeFrame 按协商 wire 编码。
func (c *Client) encodeFrame(msg *protocol.Message) (outFrame, error) {
	if c.wire == protocol.WireJSON {
		b, err := protocol.EncodeJSONMessage(msg)
		if err != nil {
			return outFrame{}, err
		}
		return outFrame{messageType: websocket.TextMessage, data: b}, nil
	}
	b, err := protocol.EncodeBinaryMessage(msg)
	if err != nil {
		return outFrame{}, err
	}
	return outFrame{messageType: websocket.BinaryMessage, data: b}, nil
}

// decodeFrame 校验帧类型并按协商 wire 解码。
func (c *Client) decodeFrame(frameType int, data []byte) (*protocol.Message, error) {
	if c.wire == protocol.WireJSON {
		if frameType != websocket.TextMessage {
			return nil, fmt.Errorf("ws client: expected text frame, got %d", frameType)
		}
		return protocol.DecodeJSONMessage(data)
	}
	if frameType != websocket.BinaryMessage {
		return nil, fmt.Errorf("ws client: expected binary frame, got %d", frameType)
	}
	return protocol.DecodeBinaryMessage(data)
}

// buildFrames 单帧或分片编码；ChunkTotal 线上存实际片数-1。
func (c *Client) buildFrames(flags protocol.Flags, routeID uint16, payload []byte, seq, reqSeq uint32) ([]outFrame, error) {
	if len(payload) <= c.opts.MaxChunkSize {
		msg := &protocol.Message{
			Header:  protocol.Header{Flags: flags, RouteID: routeID, Seq: seq},
			Payload: payload,
		}
		if flags.MsgType == protocol.MsgTypeResponse {
			msg.RequestSeq = reqSeq
		}
		f, err := c.encodeFrame(msg)
		if err != nil {
			return nil, err
		}
		return []outFrame{f}, nil
	}

	chunkSize := c.opts.MaxChunkSize
	count := (len(payload) + chunkSize - 1) / chunkSize
	if count > 256 {
		return nil, fmt.Errorf("ws client: payload needs %d chunks, max 256", count)
	}
	crc := protocol.CRC32(payload)

	frames := make([]outFrame, 0, count)
	for i := 0; i < count; i++ {
		start := i * chunkSize
		end := start + chunkSize
		if end > len(payload) {
			end = len(payload)
		}
		chunk := payload[start:end]
		msg := &protocol.Message{
			Header: protocol.Header{
				Flags:      flags,
				RouteID:    routeID,
				Seq:        seq,
				ChunkIndex: uint8(i),
				ChunkTotal: uint8(count - 1),
			},
			Payload:   chunk,
			ChunkSize: uint32(len(chunk)),
			TotalSize: uint32(len(payload)),
			CRC32:     crc,
		}
		if flags.MsgType == protocol.MsgTypeResponse {
			msg.RequestSeq = reqSeq
		}
		f, err := c.encodeFrame(msg)
		if err != nil {
			return nil, err
		}
		frames = append(frames, f)
	}
	return frames, nil
}
