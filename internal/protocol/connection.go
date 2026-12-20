package protocol

import (
    "fmt"
    "sync"
)

type ProtocolConnection struct {
    mu sync.Mutex

    frontend *StreamParser
    backend  *StreamParser

    machine *stateMachine
}

func NewProtocolConnection() *ProtocolConnection {
    return &ProtocolConnection{
        frontend: NewStreamParser(
            FrontendToBackend,
            FramingStartup,
        ),
        backend: NewStreamParser(
            BackendToFrontend,
            FramingRegular,
        ),
        machine: newStateMachine(),
    }
}

func (c *ProtocolConnection) State() ProtocolState {
    c.mu.Lock()
    defer c.mu.Unlock()

    return c.machine.State()
}

func (c *ProtocolConnection) Snapshot() ProtocolSnapshot {
    c.mu.Lock()
    defer c.mu.Unlock()

    return c.machine.Snapshot()
}

// Accepts bytes from either side of the connection. It may return events
// from either direction. Processing a packet can change the framing mode
// of the other parser and make its buffered bytes parseable.
func (c *ProtocolConnection) Feed(
    direction Direction,
    data []byte,
) ([]ProtocolEvent, error) {
    c.mu.Lock()
    defer c.mu.Unlock()

    if c.machine.State() == StateClosing {
        return nil, fmt.Errorf(
            "%w: connection is closing",
            ErrUnexpectedPacket,
        )
    }

    parser, err := c.parserFor(direction)
    if err != nil {
        return nil, err
    }

    var events []ProtocolEvent

    packet, err := parser.Feed(data)
    if err != nil {
        return events, err
    }

    if packet != nil {
        if err := c.processPacket(direction, packet, &events); err != nil {
            return events, err
        }
    }

    if c.machine.State() == StateClosing {
        return events, nil
    }

    // Drain any packets that became parseable.
    for {
        processed := false

        for _, nextDirection := range []Direction{
            FrontendToBackend,
            BackendToFrontend,
        } {
            // Frontend bytes must remain buffered until the backend tells
            // us whether encryption was accepted or rejected.
            if nextDirection == FrontendToBackend &&
                c.machine.State() == StateAwaitNegotiation {
                continue
            }

            nextParser, _ := c.parserFor(nextDirection)

            packet, err := nextParser.Feed(nil)
            if err != nil {
                return events, err
            }

            if packet == nil {
                continue
            }

            if err := c.processPacket(
                nextDirection,
                packet,
                &events,
            ); err != nil {
                return events, err
            }

            if c.machine.State() == StateClosing {
                return events, nil
            }

            processed = true
            break
        }

        if !processed {
            break
        }
    }

    return events, nil
}

func (c *ProtocolConnection) parserFor(
    direction Direction,
) (*StreamParser, error) {
    switch direction {
    case FrontendToBackend:
        return c.frontend, nil

    case BackendToFrontend:
        return c.backend, nil

    default:
        return nil, ErrInvalidDirection
    }
}

func (c *ProtocolConnection) processPacket(
    direction Direction,
    packet *StreamPacket,
    events *[]ProtocolEvent,
) error {
    event, err := c.machine.Process(direction, packet)
    if err != nil {
        return err
    }

    // Update modes before draining either parser again.
    c.updateParserModes(packet)

    *events = append(*events, event)

    return nil
}

func (c *ProtocolConnection) updateParserModes(
    packet *StreamPacket,
) {
    switch packet.Kind {
    case StreamStartupPacket:
        if packet.Startup == nil {
            return
        }

        switch packet.Startup.Kind {
        case StartupPacketSSLRequest,
            StartupPacketGSSENCRequest:

            // Do not interpret frontend bytes until the backend responds.
            c.frontend.SetMode(FramingPaused)
            c.backend.SetMode(FramingNegotiation)

        case StartupPacketMessage:
            c.frontend.SetMode(FramingRegular)
            c.backend.SetMode(FramingRegular)
        }

    case StreamNegotiationResponse:
        switch packet.NegotiationResponse {
        case 'N':
            // Encryption rejected. The frontend can now send its
            // ordinary StartupMessage.
            c.frontend.SetMode(FramingStartup)

            // Keep the backend ready for a possible subsequent
            // negotiation response until the StartupMessage arrives.
            c.backend.SetMode(FramingNegotiation)

        case 'S', 'G':
            // Encryption accepted.
            c.frontend.SetMode(FramingOpaque)
            c.backend.SetMode(FramingOpaque)
        }
    }
}