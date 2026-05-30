package mqtt

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
)

const (
	CONNECT     = 1
	CONNACK     = 2
	PUBLISH     = 3
	PUBACK      = 4
	SUBSCRIBE   = 8
	SUBACK      = 9
	DISCONNECT  = 14
)

type subscriber struct {
	conn   net.Conn
	topic  string
	qos    byte
}

type Broker struct {
	addr        string
	mu          sync.RWMutex
	subscribers map[string][]*subscriber
	stopCh      chan struct{}
	listener    net.Listener
}

func NewBroker(addr string) *Broker {
	return &Broker{
		addr:        addr,
		subscribers: make(map[string][]*subscriber),
		stopCh:      make(chan struct{}),
	}
}

func (b *Broker) Start() error {
	listener, err := net.Listen("tcp", b.addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	b.listener = listener

	log.Printf("MQTT Broker started on %s", b.addr)

	go func() {
		for {
			select {
			case <-b.stopCh:
				return
			default:
				conn, err := listener.Accept()
				if err != nil {
					select {
					case <-b.stopCh:
						return
					default:
						log.Printf("Accept error: %v", err)
						continue
					}
				}
				go b.handleConnection(conn)
			}
		}
	}()

	return nil
}

func (b *Broker) Stop() {
	close(b.stopCh)
	if b.listener != nil {
		b.listener.Close()
	}
	log.Println("MQTT Broker stopped")
}

func (b *Broker) handleConnection(conn net.Conn) {
	defer conn.Close()
	reader := bufio.NewReader(conn)

	for {
		select {
		case <-b.stopCh:
			return
		default:
			packetType, flags, remainingLength, err := readFixedHeader(reader)
			if err != nil {
				if err != io.EOF {
					log.Printf("Read header error: %v", err)
				}
				return
			}

			payload := make([]byte, remainingLength)
			if _, err := io.ReadFull(reader, payload); err != nil {
				log.Printf("Read payload error: %v", err)
				return
			}

			if err := b.handlePacket(conn, packetType, flags, payload); err != nil {
				log.Printf("Handle packet error: %v", err)
				return
			}
		}
	}
}

func (b *Broker) handlePacket(conn net.Conn, packetType byte, flags byte, payload []byte) error {
	switch packetType {
	case CONNECT:
		return b.handleConnect(conn, payload)
	case PUBLISH:
		return b.handlePublish(flags, payload)
	case SUBSCRIBE:
		return b.handleSubscribe(conn, payload)
	case DISCONNECT:
		b.removeSubscriber(conn)
		return nil
	default:
		return nil
	}
}

func (b *Broker) handleConnect(conn net.Conn, payload []byte) error {
	protoLen := binary.BigEndian.Uint16(payload[0:2])
	protoName := string(payload[2 : 2+protoLen])
	_ = payload[2+protoLen]
	connectFlags := payload[3+protoLen]
	_ = binary.BigEndian.Uint16(payload[4+protoLen : 6+protoLen])

	clientIDLen := binary.BigEndian.Uint16(payload[6+protoLen : 8+protoLen])
	clientID := string(payload[8+protoLen : 8+protoLen+clientIDLen])

	_ = protoName
	_ = connectFlags
	_ = clientID

	connack := []byte{CONNACK << 4, 2, 0, 0}
	_, err := conn.Write(connack)
	if err != nil {
		return fmt.Errorf("write connack: %w", err)
	}

	log.Printf("Client connected: %s", clientID)
	return nil
}

func (b *Broker) handlePublish(flags byte, payload []byte) error {
	topicLen := binary.BigEndian.Uint16(payload[0:2])
	topic := string(payload[2 : 2+topicLen])

	qos := (flags >> 1) & 0x03
	offset := 2 + topicLen

	if qos > 0 {
		offset += 2
	}

	message := payload[offset:]

	b.mu.RLock()
	subs, exists := b.subscribers[topic]
	b.mu.RUnlock()

	if exists {
		for _, sub := range subs {
			packet := make([]byte, 0, len(payload)+2)
			packet = append(packet, PUBLISH<<4|(qos<<1))
			packet = append(packet, encodeRemainingLength(len(payload))...)
			packet = append(packet, payload...)
			_, err := sub.conn.Write(packet)
			if err != nil {
				log.Printf("Publish to subscriber error: %v", err)
			}
		}
	}

	return nil
}

func (b *Broker) handleSubscribe(conn net.Conn, payload []byte) error {
	packetID := binary.BigEndian.Uint16(payload[0:2])
	offset := 2

	var topics []string
	var qosCodes []byte

	for offset < len(payload) {
		topicLen := binary.BigEndian.Uint16(payload[offset : offset+2])
		offset += 2
		topic := string(payload[offset : offset+int(topicLen)])
		offset += int(topicLen)
		qos := payload[offset]
		offset++

		topics = append(topics, topic)
		qosCodes = append(qosCodes, qos)

		b.mu.Lock()
		sub := &subscriber{
			conn:  conn,
			topic: topic,
			qos:   qos,
		}
		b.subscribers[topic] = append(b.subscribers[topic], sub)
		b.mu.Unlock()

		log.Printf("Client subscribed to topic: %s (qos=%d)", topic, qos)
	}

	suback := make([]byte, 4)
	suback[0] = SUBACK << 4
	suback[1] = byte(2 + len(qosCodes))
	binary.BigEndian.PutUint16(suback[2:4], packetID)
	suback = append(suback, qosCodes...)

	_, err := conn.Write(suback)
	return err
}

func (b *Broker) removeSubscriber(conn net.Conn) {
	b.mu.Lock()
	defer b.mu.Unlock()

	for topic, subs := range b.subscribers {
		filtered := make([]*subscriber, 0, len(subs))
		for _, sub := range subs {
			if sub.conn != conn {
				filtered = append(filtered, sub)
			}
		}
		if len(filtered) > 0 {
			b.subscribers[topic] = filtered
		} else {
			delete(b.subscribers, topic)
		}
	}
}

func readFixedHeader(reader *bufio.Reader) (byte, byte, int, error) {
	firstByte, err := reader.ReadByte()
	if err != nil {
		return 0, 0, 0, err
	}

	packetType := (firstByte >> 4) & 0x0F
	flags := firstByte & 0x0F

	remainingLength, err := decodeRemainingLength(reader)
	if err != nil {
		return 0, 0, 0, err
	}

	return packetType, flags, remainingLength, nil
}

func decodeRemainingLength(reader *bufio.Reader) (int, error) {
	multiplier := 1
	value := 0
	for i := 0; i < 4; i++ {
		encodedByte, err := reader.ReadByte()
		if err != nil {
			return 0, err
		}
		value += int(encodedByte&127) * multiplier
		multiplier *= 128
		if (encodedByte & 128) == 0 {
			break
		}
	}
	return value, nil
}

func encodeRemainingLength(length int) []byte {
	var result []byte
	for {
		encodedByte := byte(length % 128)
		length /= 128
		if length > 0 {
			encodedByte |= 128
		}
		result = append(result, encodedByte)
		if length <= 0 {
			break
		}
	}
	return result
}

func (b *Broker) GetSubscriberCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()

	count := 0
	for _, subs := range b.subscribers {
		count += len(subs)
	}
	return count
}

func (b *Broker) GetTopics() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()

	topics := make([]string, 0, len(b.subscribers))
	for topic := range b.subscribers {
		topics = append(topics, topic)
	}
	return topics
}
