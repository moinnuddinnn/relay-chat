"""Black-box tests using real TCP sockets and a temporary SQLite database."""
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]


class Peer:
    def __init__(self, port):
        self.sock = socket.create_connection(('127.0.0.1', port), timeout=2)
        self.reader = self.sock.makefile('rb')
        self.expect('OK WELCOME')

    def send(self, text):
        self.sock.sendall(text.encode('ascii'))

    def expect(self, prefix, contains=None):
        for _ in range(200):
            raw = self.reader.readline()
            if not raw:
                raise AssertionError(f'EOF waiting for {prefix!r}')
            line = raw.decode('ascii').rstrip('\n')
            if line.startswith(prefix) and (contains is None or contains in line):
                return line
        raise AssertionError(f'No matching line: {prefix} {contains}')

    def close(self):
        self.reader.close()
        self.sock.close()


class Integration(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / 'test.db'
        self.peers = []
        self.proc = None
        self.start_server()

    def start_server(self):
        with socket.socket() as s:
            s.bind(('127.0.0.1', 0))
            self.port = s.getsockname()[1]
        self.proc = subprocess.Popen([str(ROOT / 'relay-server'), str(self.port), str(self.db)],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.fail(self.proc.stderr.read().decode())
            try:
                with socket.create_connection(('127.0.0.1', self.port), timeout=.1):
                    return
            except OSError:
                time.sleep(.02)
        self.fail('Server failed to listen')

    def stop_server(self):
        for peer in self.peers:
            peer.close()
        self.peers.clear()
        if self.proc:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
            self.proc.stderr.close()
            self.proc = None

    def tearDown(self):
        self.stop_server()
        self.tmp.cleanup()

    def peer(self, name=None):
        p = Peer(self.port)
        self.peers.append(p)
        if name:
            p.send(f'/nick {name}\n')
            p.expect('OK NICK', name)
        return p

    def test_01_fanout_and_sender_echo(self):
        a, b = self.peer('alice'), self.peer('bob')
        a.send('hello world\n')
        self.assertIn('#lobby alice hello world', a.expect('MSG '))
        self.assertIn('#lobby alice hello world', b.expect('MSG '))

    def test_02_fragmentation_and_coalescing(self):
        a, b = self.peer('alice'), self.peer('bob')
        a.send('frag')
        time.sleep(.04)
        a.send('mented\r\nsecond\nthird\n')
        for body in ['fragmented', 'second', 'third']:
            self.assertTrue(b.expect('MSG ').endswith('alice ' + body))

    def test_03_unique_nickname_and_validation(self):
        self.peer('alice')
        b = self.peer()
        b.send('/nick alice\n/nick bad name\n/nick guest-12\n')
        b.expect('ERR nickname taken')
        b.expect('ERR invalid nickname')
        b.expect('ERR invalid nickname')

    def test_04_room_isolation(self):
        a, b, c = self.peer('alice'), self.peer('bob'), self.peer('carol')
        for p in [a, b]:
            p.send('/join dev\n')
            p.expect('OK JOIN #dev')
            p.expect('END HISTORY')
        a.send('room-only\n')
        b.expect('MSG ', '#dev alice room-only')
        c.send('/ping\n')
        for _ in range(20):
            line = c.reader.readline().decode()
            self.assertNotIn('room-only', line)
            if line.startswith('OK PONG'):
                break
        else:
            self.fail('missing PONG')

    def test_05_private_messages_not_persisted(self):
        a, b, c = self.peer('alice'), self.peer('bob'), self.peer('carol')
        b.send('/join dev\n')
        b.expect('END HISTORY')
        a.send('/msg bob secret\n')
        b.expect('DM ', 'alice bob secret')
        a.expect('DM ', 'alice bob secret')
        c.send('/ping\n')
        while True:
            line = c.reader.readline().decode()
            self.assertNotIn('secret', line)
            if line.startswith('OK PONG'):
                break
            self.assertTrue(line)
        with sqlite3.connect(self.db) as conn:
            self.assertEqual(conn.execute('SELECT count(*) FROM messages').fetchone()[0], 0)

    def test_06_history_and_restart(self):
        a = self.peer('alice')
        a.send('/join research\n')
        a.expect('END HISTORY')
        a.send('first\nsecond\n')
        a.expect('MSG ', 'first')
        a.expect('MSG ', 'second')
        self.stop_server()
        self.start_server()
        b = self.peer('bob')
        b.send('/rooms\n')
        b.expect('ROOM #research')
        b.expect('END ROOMS')
        b.send('/join research\n')
        b.expect('OK JOIN #research')
        b.expect('HIST ', 'alice first')
        b.expect('HIST ', 'alice second')
        b.expect('END HISTORY')
        b.send('/history 1\n')
        b.expect('HIST ', 'alice second')
        b.expect('END HISTORY')

    def test_07_who_rooms_and_stats(self):
        a, b = self.peer('alice'), self.peer('bob')
        a.send('/who\n')
        names = set()
        while True:
            line = a.reader.readline().decode().strip()
            if line.startswith('USER '):
                names.add(line.split()[1])
            if line == 'END WHO':
                break
            self.assertTrue(line)
        self.assertTrue({'alice', 'bob'} <= names)
        b.send('/stats\n')
        self.assertIn('rooms=1', b.expect('OK STATS'))

    def test_08_invalid_frames_disconnect(self):
        for bad in [b'a' * 1025, b'bad\x1b[2J\n', b'bad\x00\n']:
            a = self.peer()
            a.sock.sendall(bad)
            try:
                # A presence event may already have been queued before rejection.
                for _ in range(200):
                    line = a.reader.readline()
                    if not line:
                        break
                    self.assertTrue(line.startswith(b'EVENT '), line)
                else:
                    self.fail('invalid frame did not disconnect peer')
            except ConnectionResetError:
                pass
        b = self.peer()
        b.send('/ping\n')
        b.expect('OK PONG')

    def test_09_rate_limit(self):
        a = self.peer()
        a.send('/ping\n' * 30)
        a.expect('ERR rate limit')
        time.sleep(.3)
        a.send('/ping\n')
        a.expect('OK PONG')

    def test_10_graceful_quit(self):
        a, b = self.peer('alice'), self.peer('bob')
        a.send('/quit\n')
        a.expect('OK BYE')
        self.assertEqual(a.reader.readline(), b'')
        b.expect('EVENT ', 'alice left')

    def test_11_native_client(self):
        a = self.peer('alice')
        result = subprocess.run([str(ROOT / 'relay-client'), '127.0.0.1', str(self.port)],
                                input='/nick native\nhello from C\n/ping\n/quit\n',
                                text=True, capture_output=True, timeout=6)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('OK NICK native', result.stdout)
        self.assertIn('OK PONG', result.stdout)
        self.assertIn('OK BYE', result.stdout)
        a.expect('MSG ', 'native hello from C')

    def test_12_many_clients(self):
        peers = [self.peer(f'user{i}') for i in range(32)]
        peers[0].send('fanout check\n')
        for p in peers:
            p.expect('MSG ', 'user0 fanout check')


if __name__ == '__main__':
    unittest.main(verbosity=2)
