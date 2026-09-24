package odin_nb

import "core:fmt"
import "core:net"

listen_nb :: proc(r: ^Reactor, endpoint: net.Endpoint) -> (^Server, bool) {
    socket, socket_err := net.listen_tcp(endpoint)
    if socket_err != nil {
        fmt.eprintfln("Unable to listen on {}", net.to_string(endpoint))
        return nil, true
    }

    if e := net.set_blocking(socket, false); e != nil {
        fmt.eprintfln("Unable to set tcp server to non-blocking: {}", e)
        return nil, true
    }

    socket_fd := uintptr(socket)
    server := new(Server)
    server^ = Server {
        fd = socket_fd,
        callback = accept_nb,
        interests = { .Read },
        socket = socket,
    }

    r.handles[socket_fd] = server
    update_changelist(r, server)
    fmt.printfln("Server now listening on {}", net.to_string(endpoint))

    return server, false
}

accept_nb :: proc(r: ^Reactor, serverptr: rawptr, events: EventsBitSet) {
    if .Readable in events {
        s := (^Server)(serverptr)^

        if s.client_count >= MAX_CONNECTIONS do return

        socket, socket_endpoint, socket_err := net.accept_tcp(s.socket)
        #partial switch socket_err {
        case nil:
                if e := net.set_blocking(socket, false); e != nil {
                    fmt.eprintfln("Unable to set tcp client to non-blocking: {}", e)
                    return
                }

                socket_fd := uintptr(socket)
                client := new(Client)
                client^ = Client {
                    fd = socket_fd,
                    callback = handle_client_nb,
                    endpoint = socket_endpoint,
                    interests = { .Read },
                    socket = socket,
                }

                r.handles[socket_fd] = client
                update_changelist(r, client)
                s.client_count += 1

                fmt.printfln(
                    "Accepting connection from {}",
                    net.endpoint_to_string(socket_endpoint),
                )
            case .Interrupted, .Would_Block:
                return
            case:
                fmt.eprintfln("Unable to accept tcp client: {}", socket_err)
                return
        }
    }
}

handle_client_nb :: proc(r: ^Reactor, clientptr: rawptr, events: EventsBitSet) {
    client := (^Client)(clientptr)

    if .Readable in events do receive_nb(r, client)
    if .Writable in events do send_nb(r, client)

    update_changelist(r, client)
}

receive_nb :: proc(r: ^Reactor, client: ^Client) {
    input: [4096]byte

    max_read_size := min(MAX_BUFFERED_INPUT - len(client.buffer), len(input))
    if max_read_size <= 0 do return

    read_count, read_err := net.recv_tcp(client.socket, input[:max_read_size])

    #partial switch read_err {
    case nil:
        if read_count > 0 {
            fmt.printfln("Read {} bytes from {}", read_count, net.to_string(client.endpoint))
            client.interests += { .Write }
            append(&client.buffer, ..input[:read_count])
        }
        else {
            client.interests -= { .Read }
            return
        }
    case .Interrupted, .Would_Block:
        return
    case:
        fmt.eprintfln("Should close connection because of an error? Err: ", read_err)
        return
    }

}

send_nb :: proc(r: ^Reactor, client: ^Client) {
    write_count, write_err := net.send_tcp(client.socket, client.buffer[client.send_offset:])

    client.send_offset += write_count
    fmt.printfln("Wrote {} bytes to {}", write_count, net.to_string(client.endpoint))

    if client.send_offset == len(client.buffer) {
        clear(&client.buffer)
        client.send_offset = 0
        client.interests -= { .Write }
    }

    #partial switch write_err {
    case nil, .Interrupted, .Would_Block:
        return
    case:
        fmt.eprintfln("Encountered error when writing to {}: {}", net.to_string(client.endpoint), write_err)
        // TODO: Maybe close?
        return
    }
}

Server :: struct {
    using _:        Handle,
    client_count:   int,
    socket:         net.TCP_Socket,
}

Client :: struct {
    using _:        Handle,
    buffer:         [dynamic]byte,
    endpoint:       net.Endpoint,
    send_offset:    int,
    socket:         net.TCP_Socket,
}

MAX_CONNECTIONS :: 10_000
MAX_BUFFERED_INPUT :: (64 * 1024)
