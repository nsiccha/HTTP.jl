using Test
using HTTP
using Reseau

# The peer withholds the rest of the response until the consumer closes. A
# successful prefix read therefore proves progress without a clock assertion.
function _with_withheld_response(f, framing, payload)
    listener = Reseau.TCP.listen(Reseau.TCP.loopback_addr(0))
    addr = Reseau.TCP.addr(listener)::Reseau.TCP.SocketAddrV4
    peer = @async begin
        conn = Reseau.TCP.accept(listener)
        try
            HTTP.read_request(HTTP._ConnReader(conn))
            write(conn, "HTTP/1.1 200 OK\r\n" * framing)
            write(conn, payload)
            @test eof(conn)
        finally
            close(conn)
        end
    end
    try
        HTTP.open("GET", "http://127.0.0.1:$(Int(addr.port))/"; retry=false) do stream
            HTTP.startread(stream)
            try
                f(stream)
            finally
                close(stream)
            end
        end
        fetch(peer)
    finally
        close(listener)
    end
end

@testset "HTTP/1 streaming reads return before a withheld body remainder" begin
    for framing in (
        "Content-Length: 5\r\nConnection: close\r\n\r\n",
        "Content-Length: 1000000000\r\n\r\n",
        "Transfer-Encoding: chunked\r\n\r\n100000\r\n",
        # Even the CRLF after an otherwise complete chunk can be withheld.
        "Transfer-Encoding: chunked\r\n\r\n5\r\n",
        "Connection: close\r\n\r\n",
    )
        @testset "$framing" begin
            _with_withheld_response(framing, "12345") do stream
                buf = zeros(UInt8, 4)
                @test readbytes!(stream, buf, 4) == 4
                @test String(buf) == "1234"
            end
            _with_withheld_response(framing, "12345") do stream
                @test read(stream, UInt8) == UInt8('1')
            end
            _with_withheld_response(framing, "12345") do stream
                @test !eof(stream)
            end
            _with_withheld_response(framing, "12345") do stream
                bytes = readavailable(stream)
                @test !isempty(bytes)
                @test startswith("12345", String(bytes))
            end
        end
    end
end

@testset "HTTP/1 decoded streaming prefixes" begin
    for (encoding, compressor) in (("gzip", HTTP.CodecZlib.GzipCompressor),
                                   ("deflate", HTTP.CodecZlib.ZlibCompressor))
        payload = transcode(compressor, collect(codeunits("12345")))
        for framing in ("Content-Length: 1000000000\r\n", "Transfer-Encoding: chunked\r\n")
            headers = framing * "Content-Encoding: $encoding\r\n\r\n"
            startswith(framing, "Transfer") && (headers *= "100000\r\n")
            _with_withheld_response(headers, payload) do stream
                buf = zeros(UInt8, 4)
                @test readbytes!(stream, buf, 4) == 4
                @test String(buf) == "1234"
            end
        end
    end
end

@testset "HTTP/1 partial body accounting and framing validation" begin
    for body in (HTTP.FixedLengthBody(IOBuffer("12345"), 1000000000),
                 HTTP.ChunkedBody(IOBuffer("100000\r\n12345")))
        dst = zeros(UInt8, 8192)
        @test HTTP.body_read!(body, dst) == 5
        @test String(dst[1:5]) == "12345"
        @test_throws HTTP.ParseError HTTP.body_read!(body, dst)
    end
    eofbody = HTTP.EOFBody(IOBuffer("12345"))
    dst = zeros(UInt8, 8192)
    @test HTTP.body_read!(eofbody, dst) == 5
    @test HTTP.body_read!(eofbody, dst) == 0

    # Chunk terminators are checked on the next read, before any next chunk.
    chunked = HTTP.ChunkedBody(IOBuffer("5\r\n12345!\n0\r\n\r\n"))
    @test HTTP.body_read!(chunked, dst) == 5
    @test_throws HTTP.ParseError HTTP.body_read!(chunked, dst)

    wire = IOBuffer("5\r\n12345\r\n2\r\n67\r\n0\r\nX-End: yes\r\n\r\nNEXT")
    chunked = HTTP.ChunkedBody(wire)
    @test HTTP.body_read!(chunked, UInt8[]) == 0
    @test HTTP.body_read!(chunked, dst) == 5
    @test HTTP.body_read!(chunked, dst) == 2
    @test String(dst[1:2]) == "67"
    @test HTTP.body_read!(chunked, dst) == 0
    @test HTTP.header(HTTP.trailers(chunked), "X-End") == "yes"
    @test read(wire, String) == "NEXT"
end
