# Name: <your full name> (<your student number>), <partner> (<their number>)
"""The sending half of the protocol: Go-Back-N and Selective Repeat.

Stop-and-wait is Go-Back-N with a window of one, so build task 1 in a way that
task 2 can widen rather than replace.

Everything below the GIVEN line is written for you, including the argument
parser and the reading of the input file. Implement the class above it.
"""

import argparse
import socket
import sys
import threading
import time

import config
import segment
from segment import RDTSegment, RdtBuffer


class Sender:
    """One direction of a connection, from the application into the channel.

    Two threads. The application thread calls send() and close(); the network
    thread you start in start() owns the socket, receives acknowledgements and
    runs the retransmission timers. They share the window, so decide which lock
    protects which variable and write it down here -- you will be asked.
    """

    def __init__(self, sock, channelAddr, protocol):
        """Set up the window and the timers.

        The window is a segment.RdtBuffer. Size it with config.WINDOW for now.
        In task 5 you replace that with segment.checkWindow(protocol), which
        returns the same number but refuses to run when the configured window is
        too wide for the sequence space; leave it as config.WINDOW until you
        have written windowLimit, because checkWindow asks windowLimit for the
        answer and cannot work before it exists.

        The buffer owns base, next and the segments themselves, so this class
        never touches slots directly: it calls putNext to admit a segment, get
        to fetch one for retransmission, markAcked when an ACK arrives, and
        setLimit when flow control or congestion control narrows the window.

        Beside it you need the receiver's advertised window and your timer
        deadlines, and one threading.Lock of your own to protect them. That lock
        is yours and is not the buffer's: RdtBuffer has its own Condition
        guarding slots, base and next, and never needs yours. Two primitives,
        two jobs -- a Condition where a thread has to wait for the buffer to
        change, a plain Lock where it only has to read and write your own
        fields without another thread doing so at the same time.

        The indices the buffer keeps never wrap; reduce them into the sequence
        space only when a segment is built, so exactly one place in your code
        has to think about wrapping.

        Timers are deadlines, not threads. Keep the time by which an ACK must
        arrive, and None when no timer is running: one deadline for the whole
        window under Go-Back-N, one per segment under Selective Repeat --
        RDTSegment already has a `deadline` attribute for exactly that.
        Cancelling a timer is then an assignment. The value is config.RTO_INIT
        and it does not change; measuring the path is the bonus.
        """
        self.sock = sock
        self.channelAddr = channelAddr
        self.protocol = protocol
        self.window = segment.checkWindow(protocol)
        self.buf = RdtBuffer(self.window)
        self.lock = threading.Lock()

        # Application owns nextIndex. self.lock protects deadline and seg.deadline.
        # The handout selects the bonus experiment with both buffers set to 64.
        bonus = getattr(config, "CONGESTION_CONTROL",
                        config.WINDOW == 64 and config.RCV_BUF == 64)
        self.cwnd = 1.0 if protocol == "gbn" and bonus else None
        self.ssthresh = self.window
        self.advertised = self.window
        self.duplicateAcks = 0
        if self.cwnd is not None:
            self.buf.setLimit(1)
        self.nextIndex = 0
        self.deadline = None
        self.lastAckTime = time.monotonic()
        self.giveUp = 20 * config.RTO_INIT
        self.failed = None

    def start(self):
        """Start the network thread.

        That thread is one loop and nothing else. Give the socket a short
        timeout -- a few milliseconds -- so it wakes whether or not a datagram
        arrived, and each time round:

            * if a datagram arrived, validate it and act on it: an ACK marks
              its segment, may advance base, and clears that segment's
              deadline. Task 3 also reads rcvWin off it and calls setLimit.
            * then compare time.monotonic() against the deadlines you kept and
              retransmit whatever has expired, emitting traceTimeout first.

        Do the socket call outside the buffer's Condition, never inside it.
        """
        self.sock.settimeout(0.005)
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        running = True
        while running == True:
            try:
                self._poll()

            except OSError:
                if self.failed == None:
                    self.failed = "socket error"
                self.buf.close()
                running = False

    def _poll(self):
        gotData = False
        data = None

        try:
            data, addr = self.sock.recvfrom(65535)
            gotData = addr == self.channelAddr

        except (socket.timeout, ConnectionResetError):
            gotData = False

        if gotData == True:
            self._handleAck(data)

        self._checkTimer()

    def _handleAck(self, data):
        reason = RDTSegment.validate(data)
        if reason != None:
            if reason == "checksum":
                segment.traceCorrupt(-1)
            else:
                segment.traceDrop(-1, reason)
            
            return

        ack = RDTSegment.unpack(data)
        if not ack.isAck or ack.length:
            return

        with self.buf.cv:
            base, nextSeq = self.buf.base, self.buf.next
            index = base + (ack.ackNum - base) % segment.space()
            pending = self.buf.get(index)
            valid = (ack.ackNum < segment.space()
                     and segment.inWindow(ack.ackNum, base, nextSeq - base) and pending is not None
                     and not pending.acked and pending.isFin == ack.isFin)
            if valid:
                self.advertised = ack.rcvWin
                if self.cwnd is None:
                    self.buf.setLimit(min(ack.rcvWin, self.window))
                else:
                    self.duplicateAcks = 0
                    if not ack.isFin:
                        self.cwnd += 1 if self.cwnd < self.ssthresh else 1 / self.cwnd
                    self._limitWindow()
            segment.traceRecv(ack, base, nextSeq, self.buf.limit)
        if not valid:
            if (self.cwnd is not None and not ack.isFin and base > 0 and base < nextSeq
                    and ack.ackNum == segment.mask(base - 1)):
                self.duplicateAcks += 1
                oldest = self.buf.get(base)
                if self.duplicateAcks == 3 and oldest is not None and not oldest.isFin:
                    self.ssthresh = max(2, self.cwnd / 2)
                    self.cwnd = self.ssthresh
                    self._limitWindow()
                    self.sock.sendto(oldest.pack(), self.channelAddr)
                    self._traceSend(oldest, base, nextSeq)
                    with self.lock:
                        self.deadline = time.monotonic() + config.RTO_INIT
            return
        self.lastAckTime = time.monotonic()

        if self.protocol == "gbn":
            i = base
            while i <= index:
                self.buf.markAcked(i)
                i = i + 1

            self.lock.acquire()
            if self.buf.outstanding() == 0:
                self.deadline = None
            else:
                self.deadline = time.monotonic() + config.RTO_INIT

            self.lock.release()

        else:
            seg = self.buf.get(index)
            if seg != None:
                self.lock.acquire()
                seg.deadline = None
                self.lock.release()
                self.buf.markAcked(index)

    def _limitWindow(self):
        self.buf.setLimit(min(self.window, self.advertised, int(self.cwnd)))

    def _traceSend(self, seg, base, nextSeq):
        cwnd = None if self.cwnd is None else int(self.cwnd)
        segment.traceSend(seg, base, nextSeq, self.buf.limit, cwnd=cwnd)

    def _checkTimer(self):
        now = time.monotonic()

        if self.buf.outstanding() > 0 and now - self.lastAckTime > self.giveUp:
            if self.failed == None:
                self.failed = "no ACK from the receiver for %.1f seconds" % self.giveUp
                self.buf.close()

            return

        base = self.buf.base
        nextSeq = self.buf.next

        if self.protocol == "gbn":
            timedOut = False

            self.lock.acquire()
            if self.deadline is not None and now >= self.deadline:
                timedOut = True
                self.deadline = now + config.RTO_INIT

            self.lock.release()

            if not timedOut:
                return

            if self.cwnd is not None:
                self.ssthresh = max(2, self.cwnd / 2)
                self.cwnd = 1.0
                self.duplicateAcks = 0
                self._limitWindow()
            segment.traceTimeout(segment.mask(base), base, nextSeq)

            i = base
            while i < nextSeq:
                seg = self.buf.get(i)
                if seg != None:
                    self.sock.sendto(seg.pack(), self.channelAddr)
                    self._traceSend(seg, base, nextSeq)

                i = i + 1

        else:
            i = base
            while i < nextSeq:
                seg = self.buf.get(i)
                if seg != None and seg.acked == False:
                    expired = False
                    self.lock.acquire()

                    if seg.deadline != None and now >= seg.deadline:
                        expired = True
                        seg.deadline = now + config.RTO_INIT

                    self.lock.release()

                    if expired == True:
                        segment.traceTimeout(seg.seqNum, base, nextSeq)
                        self.sock.sendto(seg.pack(), self.channelAddr)
                        self._traceSend(seg, base, nextSeq)
                i = i + 1

    def send(self, payload):
        """Hand one segment's worth of data to the protocol.

        Blocks while the window is full, and returns True once the segment has
        been accepted for transmission, or False if the transfer has failed.

        One exception to blocking: if the receiver has advertised a window of
        zero and nothing is outstanding, no acknowledgement will ever arrive to
        reopen it, because there is nothing left to acknowledge. After
        config.PERSIST seconds, transmit anyway.
        """
        seg = RDTSegment(seqNum=segment.mask(self.nextIndex), payload=payload)

        placed = False
        while placed == False:
            placed = self.buf.putNext(seg, timeout=config.PERSIST)
            if placed == False:
                if self.buf.closed == True:
                    return False
                
                if self.buf.limit == 0 and self.buf.outstanding() == 0:
                    placed = self.buf.putNext(seg, force=True)

        self.nextIndex = self.nextIndex + 1
        self._transmit(seg)
        return True

    def _transmit(self, seg):
        if self.buf.outstanding() == 1:
            self.lastAckTime = time.monotonic()

        self.sock.sendto(seg.pack(), self.channelAddr)
        self._traceSend(seg, self.buf.base, self.buf.next)

        self.lock.acquire()
        if self.protocol == "gbn":
            if self.deadline == None:
                self.deadline = time.monotonic() + config.RTO_INIT
        else:
            seg.deadline = time.monotonic() + config.RTO_INIT

        self.lock.release()

    def close(self):
        """Wait for every segment to be acknowledged, then take the connection
        down: send a FIN, retransmit it if it is lost, and return True once it
        has been acknowledged. Return False if the connection could not be
        closed. Must return within a bounded time in either case.
        """
        done = False
        while done == False:
            if self.failed != None:
                return False
            
            if self.buf.outstanding() == 0:
                done = True

            else:
                time.sleep(0.01)

        fin = RDTSegment(seqNum=segment.mask(self.nextIndex), flags=segment.FLAG_FIN)
        self.buf.putNext(fin, force=True)
        self.nextIndex = self.nextIndex + 1
        self._transmit(fin)

        done = False
        while done == False:
            if self.failed != None:
                return False
            
            if self.buf.outstanding() == 0:
                done = True
                
            else:
                time.sleep(0.01)

        return True


# ============================================================================
# GIVEN - do not modify anything below this line.
#
# Argument parsing, socket setup and the reading of the input file. The grading
# script invokes exactly these options, and none of this is what the project is
# teaching, so it is handed to you rather than assigned.
# ============================================================================

def parseArgs(argv):
    ap = argparse.ArgumentParser(description="CMPT 371 Project 3 - RDT sender")
    ap.add_argument("--channel", type=int, required=True,
                    help="the port channel.py printed for the sender side")
    ap.add_argument("--in", dest="inPath", required=True, help="file to send")
    ap.add_argument("--protocol", default="gbn", choices=("gbn", "sr"))
    ap.add_argument("--trace", default=None, help="write the event log here")
    return ap.parse_args(argv)


def openSocket():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((config.HOST, 0))
    # A generous receive buffer: a burst of acknowledgements that arrives while
    # this program is busy elsewhere is otherwise dropped by the operating
    # system, and looks exactly like loss the channel never injected.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    return sock


def main(argv=None):
    args = parseArgs(argv if argv is not None else sys.argv[1:])
    if (not isinstance(segment.SEED, int) or isinstance(segment.SEED, bool)
            or segment.SEED <= 0):
        sys.exit("set SEED at the top of segment.py to your Canvas group number")
    segment.traceOpen(args.trace)

    data = open(args.inPath, "rb").read()
    sock = openSocket()
    sender = Sender(sock, (config.HOST, args.channel), args.protocol)
    sender.start()
    for i in range(0, len(data), config.MSS):
        if not sender.send(data[i:i + config.MSS]):
            break
    try:
        ok = sender.close()
    except NotImplementedError:
        # Graceful teardown is task 4. Until it is written, give the last window
        # time to be acknowledged and then exit cleanly, so that the tasks
        # before it are still graded on the bytes that arrived rather than on
        # how the connection ended. This costs two seconds and nothing else.
        time.sleep(2.0)
        ok = True
    sock.close()
    if not ok:
        print("transfer failed: %s" % (getattr(sender, "failed", None) or "unknown"),
              file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
