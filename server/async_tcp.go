package server

import (
	"key-value_store/config"
	"key-value_store/core"
	"log"
	"net"
	"syscall"
)

var con_clients int

// RunAsyncTCPServer starts a kqueue-based event-driven TCP server.
// It uses raw system calls (no net.Conn) for maximum control and performance.
func RunAsyncTCPServer() error {
	log.Println("starting an asynchronous TCP server on", config.Host, config.Port)

	// Maximum number of events we can process per kqueue wait cycle.
	maxClients := 20000

	// Buffer where kqueue will store ready file descriptors (events).
	events := make([]syscall.Kevent_t, maxClients)

	// -----------------------------
	// 1. Create TCP listening socket
	// -----------------------------

	serverFD, err := syscall.Socket(
		syscall.AF_INET,    // IPv4
		syscall.SOCK_STREAM, // TCP
		0,
	)
	if err != nil {
		return err
	}
	defer syscall.Close(serverFD)

	// Set server socket to non-blocking mode so accept() never blocks.
	if err := syscall.SetNonblock(serverFD, true); err != nil {
		return err
	}

	// -----------------------------
	// 2. Bind socket to IP:PORT
	// -----------------------------

	ip4 := net.ParseIP(config.Host).To4()
	if ip4 == nil {
		return syscall.EINVAL
	}

	var addr [4]byte
	copy(addr[:], ip4)

	if err := syscall.Bind(serverFD, &syscall.SockaddrInet4{
		Port: config.Port,
		Addr: addr,
	}); err != nil {
		return err
	}

	// Start listening for incoming connections.
	if err := syscall.Listen(serverFD, maxClients); err != nil {
		return err
	}

	// -----------------------------
	// 3. Create kqueue instance
	// -----------------------------

	kq, err := syscall.Kqueue()
	if err != nil {
		return err
	}
	defer syscall.Close(kq)

	// Register server socket in kqueue.
	// We want to be notified when a new client tries to connect.
	serverEvent := syscall.Kevent_t{
		Ident:  uint64(serverFD),   // file descriptor to watch
		Filter: syscall.EVFILT_READ, // readable = new connection available
		Flags:  syscall.EV_ADD,      // add to kqueue
	}

	if _, err := syscall.Kevent(kq, []syscall.Kevent_t{serverEvent}, nil, nil); err != nil {
		return err
	}

	// -----------------------------
	// 4. Main event loop (reactor loop)
	// -----------------------------

	for {
		// Wait for any registered FD to become "ready"
		// This blocks until at least one event occurs.
		nevents, err := syscall.Kevent(
			kq,
			nil,
			events,
			nil,
		)
		if err != nil {
			continue
		}

		// Process all triggered events
		for i := 0; i < nevents; i++ {
			ev := events[i]
			fd := int(ev.Ident)

			// -----------------------------
			// Case 1: New incoming connection
			// -----------------------------
			if fd == serverFD {

				// Accept all pending clients (non-blocking loop)
				for {
					clientFD, _, err := syscall.Accept(serverFD)
					if err != nil {
						if err == syscall.EAGAIN {
							// No more pending connections
							break
						}
						log.Println("accept error:", err)
						break
					}

					con_clients++

					// Set client socket to non-blocking mode
					// (required for event-driven IO)
					if err := syscall.SetNonblock(clientFD, true); err != nil {
						syscall.Close(clientFD)
						continue
					}

					// Register client socket with kqueue
					// We want to know when the client sends data
					clientEvent := syscall.Kevent_t{
						Ident:  uint64(clientFD),
						Filter: syscall.EVFILT_READ, // data available to read
						Flags:  syscall.EV_ADD,
					}

					if _, err := syscall.Kevent(
						kq,
						[]syscall.Kevent_t{clientEvent},
						nil,
						nil,
					); err != nil {
						syscall.Close(clientFD)
						continue
					}
				}

				continue
			}

			// -----------------------------
			// Case 2: Client disconnected
			// -----------------------------
			// EV_EOF indicates the remote side closed connection.
			if ev.Flags&syscall.EV_EOF != 0 && ev.Data == 0 {
				removeClient(kq, fd)
				continue
			}

			// -----------------------------
			// Case 3: Client sent data
			// -----------------------------

			// Wrap raw file descriptor into a lightweight connection object
			comm := core.FDComm{
				Fd: fd,
			}

			// Read and parse incoming command from client
			cmd, err := readCommand(comm)
			if err != nil {
				removeClient(kq, fd)
				continue
			}

			// Execute command and write response back to client
			respond(cmd, comm)
		}
	}
}

// removeClient safely removes a client from kqueue and closes the socket.
func removeClient(kq int, fd int) {
	// Remove FD from kqueue monitoring
	ev := syscall.Kevent_t{
		Ident:  uint64(fd),
		Filter: syscall.EVFILT_READ,
		Flags:  syscall.EV_DELETE,
	}

	syscall.Kevent(kq, []syscall.Kevent_t{ev}, nil, nil)

	// Close OS socket
	syscall.Close(fd)

	// Update active client count
	if con_clients > 0 {
		con_clients--
	}
}