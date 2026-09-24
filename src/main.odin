package odin_nb

import "core:fmt"
import "core:net"

main :: proc() {
    reactor := Reactor {}
    init_reactor(&reactor)
    defer destroy_reactor(&reactor)

    endpoint := net.Endpoint {
        address = net.IP4_Loopback,
        port = 8989,
    }

    _, server_err := listen_nb(&reactor, endpoint)
    if server_err {
        fmt.eprintfln("Failed to spawn server, exiting...")
        return
    }

    run_reactor(&reactor)
}