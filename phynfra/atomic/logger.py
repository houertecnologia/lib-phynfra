# -*- coding: utf-8 -*-

import atexit
import json
import logging
import os
import socket
import sys
import threading
import traceback

import boto3

from datetime import datetime, timezone
from logging.handlers import TimedRotatingFileHandler
from urllib.parse import quote

from uuid_extensions import uuid7str

from phynfra.atomic.http import Fetcher

NAME = 'phynfra'

'''
Syslog severities (RFC 5424) - the position is the number: emerg = 0 ... debug = 7
'''
SEVERITIES = (
	'emerg',
	'alert',
	'crit',
	'error',
	'warning',
	'notice',
	'info',
	'debug'
)

'''
Levels written to stderr by the console - the others go to stdout
'''
STDERR = (
	'emerg',
	'alert',
	'crit',
	'error',
	'warning'
)

COLORS = {
	'emerg': '\033[31m',   # Red
	'alert': '\033[31m',   # Red
	'crit': '\033[35m',    # Magenta
	'error': '\033[35m',   # Magenta
	'warning': '\033[33m', # Yellow
	'notice': '\033[36m',  # Cyan
	'info': '\033[32m',    # Green
	'debug': '\033[90m',   # Dark grey
	'RESET': '\033[39m'
}

'''
Google Cloud Logging severities
'''
GOOGLE = {
	'emerg': 'EMERGENCY',
	'alert': 'ALERT',
	'crit': 'CRITICAL',
	'error': 'ERROR',
	'warning': 'WARNING',
	'notice': 'NOTICE',
	'info': 'INFO',
	'debug': 'DEBUG'
}

FORMATS = (
	'plain',
	'object'
)

def report (step, cause):
	'''
	Reports on stderr a failure of the logger itself, naming the step that failed - never raises
	Time O(1), Space O(1)
	'''

	try:

		sys.stderr.write('🐍 %s logger [warning] :: message=failed to %s due to %s\n' % (
			datetime.now(timezone.utc).isoformat(),
			step,
			cause
		))

		sys.stderr.flush()

	except Exception:

		pass

class Log ():
	'''
	Log record - 14 fields: id, name, level, timestamp, message, label, user, error, database, model, reference, payload, coordinates, ip
	The set methods are chainable - toPlain gives the line for a person, toObject and toJson give every field
	'''

	def __init__ (self, name, level, message):
		'''
		name:str - Who is logging (system, job, module)
		level:str - emerg, alert, crit, error, warning, notice, info or debug - an unknown one is replaced by error and reported in the message
		message:str
		Time O(1), Space O(1)
		'''

		message = str(message)

		if level not in SEVERITIES:

			message = '%s (invalid level "%s" replaced by error)' % (message, level)

			level = 'error'

		self.id = uuid7str()

		self.name = str(name)

		self.level = level

		self.timestamp = datetime.now(timezone.utc)

		self.message = message

		self.label = None

		self.user = None

		self.error = None

		self.database = None

		self.model = None

		self.reference = None

		self.payload = None

		self.coordinates = None

		self.ip = None

	def setLabel (self, label):
		'''
		label:str
		'''

		self.label = label

		return self

	def setIdentity (self, user):
		'''
		user:str - Who did it
		'''

		self.user = user

		return self

	def setError (self, error):
		'''
		error:Exception|dict|str - Kept as an object: name, message, files (file:line of the traceback, from the outer to the inner call) and cause
		Time O(frames), Space O(frames)
		'''

		if error is None:

			return self

		if isinstance(error, dict):

			self.error = error

			return self

		if not isinstance(error, BaseException):

			self.error = {
				'name': 'Error',
				'message': str(error),
				'files': None,
				'cause': None
			}

			return self

		files = []

		for frame in traceback.extract_tb(error.__traceback__):

			files.append('%s:%s' % (frame.filename, frame.lineno))

		self.error = {
			'name': type(error).__name__,
			'message': str(error),
			'files': ' > '.join(files) if files else None,
			'cause': str(error.__cause__) if error.__cause__ is not None else None
		}

		return self

	def setReference (self, database, model, reference):
		'''
		database:str
		model:str - Table, collection or entity
		reference:str - Identifier of the record
		'''

		self.database = database

		self.model = model

		self.reference = reference

		return self

	def setPayload (self, payload):
		'''
		payload:any - Any JSON serializable content (what is not serializable becomes a string)
		'''

		self.payload = payload

		return self

	def setGeo (self, longitude, latitude):
		'''
		longitude:float
		latitude:float
		'''

		self.coordinates = {
			'longitude': longitude,
			'latitude': latitude
		}

		return self

	def setIp (self, ip):
		'''
		ip:str
		'''

		self.ip = ip

		return self

	def toPlain (self, color = False):
		'''
		One line for a person - the color goes only on the level
		color:bool - default: False
		Time O(message), Space O(message)
		'''

		level = self.level

		if color is True:

			level = '%s%s%s' % (
				COLORS[self.level],
				self.level,
				COLORS['RESET']
			)

		text = '🐍 %s %s [%s] :: id=%s message=%s' % (
			self.timestamp.isoformat(),
			self.name,
			level,
			self.id,
			self.message
		)

		if self.user is not None:

			text = '%s user=%s' % (text, self.user)

		if self.ip is not None:

			text = '%s ip=%s' % (text, self.ip)

		if self.error is not None:

			text = '%s error=%s files=%s' % (
				text,
				self.error.get('message') or '',
				self.error.get('files') or ''
			)

		return text

	def toObject (self):
		'''
		Dict with the 14 fields, always all of them
		Time O(1), Space O(1)
		'''

		return {
			'id': self.id,
			'name': self.name,
			'level': self.level,
			'timestamp': self.timestamp.isoformat(),
			'message': self.message,
			'label': self.label,
			'user': self.user,
			'error': self.error,
			'database': self.database,
			'model': self.model,
			'reference': self.reference,
			'payload': self.payload,
			'coordinates': self.coordinates,
			'ip': self.ip
		}

	def toJson (self):
		'''
		JSON line with the 14 fields
		Time O(payload), Space O(payload)
		'''

		return json.dumps(self.toObject(), ensure_ascii = False, default = str)

class Transport ():
	'''
	Destination of the logs - write receives every Log enabled for the level of the transport
	flush and close are called by the Logger; a transport without buffer does not need them
	'''

	def write (self, log):
		'''
		log:Log
		'''

		raise NotImplementedError('A transport must implement write')

	def flush (self):
		'''
		'''

		return None

	def close (self):
		'''
		'''

		return None

class Console (Transport):
	'''
	Console transport - warning and above go to stderr, the others to stdout
	Color only when the destination is a terminal and the variable NO_COLOR is not set
	'''

	def __init__ (self, format = 'plain'):
		'''
		format:str - plain or object - default: plain
		'''

		if format not in FORMATS:

			raise ValueError('format must be one of: %s' % ', '.join(FORMATS))

		self.format = format

	def write (self, log):
		'''
		Time O(message), Space O(message)
		'''

		destination = sys.stderr if log.level in STDERR else sys.stdout

		if self.format == 'object':

			line = log.toJson()

		else:

			color = False

			if os.environ.get('NO_COLOR', '') == '':

				try:

					color = destination.isatty()

				except Exception:

					color = False

			line = log.toPlain(color = color)

		destination.write('%s\n' % line)

		destination.flush()

class File (Transport):
	'''
	File transport - one line per log, a new file every midnight (UTC), 30 days kept
	'''

	def __init__ (self, path = '%s.log' % NAME, format = 'object'):
		'''
		path:str - Log file - default: phynfra.log in the current directory
		format:str - plain or object - default: object
		'''

		if (not isinstance(path, str)) or (not path.strip()):

			raise ValueError('path must be a file path!')

		if format not in FORMATS:

			raise ValueError('format must be one of: %s' % ', '.join(FORMATS))

		self.format = format

		self.path = os.path.abspath(os.path.expanduser(path))

		try:

			os.makedirs(os.path.dirname(self.path), exist_ok = True)

			self.handler = TimedRotatingFileHandler (
				filename = self.path,
				when = 'midnight',
				interval = 1,
				backupCount = 30,
				encoding = 'utf-8',
				utc = True
			)

			self.handler.setFormatter(logging.Formatter('%(message)s'))

		except Exception as fileError:

			raise ValueError('Internal error opening the log file %s' % self.path) from fileError

	def write (self, log):
		'''
		Time O(message), Space O(message)
		'''

		line = log.toJson() if self.format == 'object' else log.toPlain()

		record = logging.makeLogRecord({
			'msg': line,
			'args': None
		})

		self.handler.acquire()

		try:

			if self.handler.shouldRollover(record):

				self.handler.doRollover()

			self.handler.stream = self.handler.stream or self.handler._open()

			self.handler.stream.write('%s\n' % line)

			self.handler.stream.flush()

		finally:

			self.handler.release()

	def close (self):
		'''
		'''

		self.handler.close()

class Buffered (Transport):
	'''
	Base of the network transports - the logs wait in a buffer and are sent in batches
	A batch is sent when the buffer reaches size, every interval seconds, and on flush or close
	A batch that fails goes back to the buffer for the next attempt (up to limit logs) and the failure is reported on stderr
	'''

	def __init__ (self, size = 100, interval = 5, limit = 10000):
		'''
		size:int - Logs that trigger a send - default: 100
		interval:float - Seconds between the sends in background - default: 5
		limit:int - Maximum logs kept after failures; the oldest are discarded - default: 10000
		'''

		if isinstance(size, bool) or (not isinstance(size, int)) or size < 1:

			raise ValueError('size must be an integer starting at 1!')

		if isinstance(interval, bool) or (not isinstance(interval, (int, float))) or interval <= 0:

			raise ValueError('interval must be a positive number, in seconds!')

		if isinstance(limit, bool) or (not isinstance(limit, int)) or limit < size:

			raise ValueError('limit must be an integer greater than or equal to size!')

		self.size = size

		self.interval = interval

		self.limit = limit

		self.buffer = []

		self.lock = threading.Lock()

		self.sending = threading.Lock()

		self.stop = threading.Event()

		self.worker = threading.Thread(target = self.__loop, daemon = True)

		self.worker.start()

	def __loop (self):
		'''
		Background send, every interval seconds
		'''

		while not self.stop.wait(self.interval):

			self.flush()

	def entry (self, log):
		'''
		What is kept in the buffer for a Log - defined by each transport
		'''

		raise NotImplementedError('A buffered transport must implement entry')

	def send (self, entries):
		'''
		Sends a batch - raises when it fails - defined by each transport
		'''

		raise NotImplementedError('A buffered transport must implement send')

	def write (self, log):
		'''
		Time O(1) amortized, Space O(buffer)
		'''

		entry = self.entry(log)

		with self.lock:

			self.buffer.append(entry)

			full = len(self.buffer) % self.size == 0

		if full:

			self.flush()

	def flush (self):
		'''
		Sends everything in the buffer - returns True when nothing is left to send
		Time O(buffer), Space O(buffer)
		'''

		with self.sending:

			with self.lock:

				entries = self.buffer

				self.buffer = []

			if len(entries) == 0:

				return True

			try:

				self.send(entries)

				return True

			except Exception as sendError:

				with self.lock:

					self.buffer = entries + self.buffer

					discarded = len(self.buffer) - self.limit

					if discarded > 0:

						self.buffer = self.buffer[discarded:]

				report('send %d log(s) by %s' % (len(entries), type(self).__name__), sendError)

				if discarded > 0:

					report('keep %d log(s) of %s, discarded' % (discarded, type(self).__name__), 'the limit of %d' % self.limit)

				return False

	def close (self):
		'''
		Stops the background send and sends what is left - reports on stderr how many logs were lost, if any
		'''

		if self.stop.is_set():

			return None

		self.stop.set()

		if self.flush() is False:

			with self.lock:

				lost = len(self.buffer)

				self.buffer = []

			report('deliver %d log(s) by %s before closing' % (lost, type(self).__name__), 'the failure above')

		return None

class CloudWatch (Buffered):
	'''
	AWS CloudWatch Logs transport - each event is a JSON with message (the plain line) and payload (the 14 fields)
	'''

	def __init__ (self, group, stream = None, credentials = None, retention = None, size = 100, interval = 5, limit = 10000):
		'''
		group:str - Log group - created when missing
		stream:str - Log stream - created when missing - default: None (name of the machine)
		credentials:dict - region, accessKey, secretKey - default: None (credentials of the environment)
		retention:int - Days of retention applied to the group - default: None (not changed)
		size, interval, limit - see Buffered
		Time O(1), Space O(1)
		'''

		if (not isinstance(group, str)) or group == '':

			raise ValueError('group must be a valid CloudWatch log group')

		if stream is None:

			stream = socket.gethostname()

		if (not isinstance(stream, str)) or stream == '':

			raise ValueError('stream must be a valid CloudWatch log stream')

		if credentials is not None and not isinstance(credentials, dict):

			raise ValueError('credentials must be a dict!')

		if retention is not None and (isinstance(retention, bool) or (not isinstance(retention, int)) or retention < 1):

			raise ValueError('retention must be a positive integer, in days!')

		self.group = group

		self.stream = stream

		try:

			if credentials:

				for name in ('region', 'accessKey', 'secretKey'):

					if not isinstance(credentials.get(name), str) or credentials.get(name) == '':

						raise ValueError('credentials must have region, accessKey and secretKey')

				self.client = boto3.client('logs', region_name = credentials['region'], aws_access_key_id = credentials['accessKey'], aws_secret_access_key = credentials['secretKey'])

			else:

				self.client = boto3.client('logs')

			try:

				self.client.create_log_group(logGroupName = group)

			except self.client.exceptions.ResourceAlreadyExistsException:

				pass

			if retention is not None:

				self.client.put_retention_policy(logGroupName = group, retentionInDays = retention)

			try:

				self.client.create_log_stream(logGroupName = group, logStreamName = stream)

			except self.client.exceptions.ResourceAlreadyExistsException:

				pass

		except Exception as startError:

			raise ValueError('Internal error preparing CloudWatch %s/%s: %s' % (group, stream, startError)) from startError

		super().__init__(size = size, interval = interval, limit = limit)

	def entry (self, log):
		'''
		'''

		return {
			'timestamp': int(log.timestamp.timestamp() * 1000),
			'message': json.dumps({
				'message': log.toPlain(),
				'payload': log.toObject()
			}, ensure_ascii = False, default = str)
		}

	def send (self, entries):
		'''
		PutLogEvents in chronological order, in batches under the limits of the service (10000 events and 1 MB)
		Time O(n log n), Space O(n)
		'''

		entries = sorted(entries, key = lambda entry: entry['timestamp'])

		batch = []

		weight = 0

		batches = [batch]

		for entry in entries:

			entryWeight = len(entry['message'].encode('utf-8')) + 26

			if len(batch) >= 10000 or (len(batch) > 0 and weight + entryWeight > 1000000):

				batch = []

				weight = 0

				batches.append(batch)

			batch.append(entry)

			weight = weight + entryWeight

		for batch in batches:

			response = self.client.put_log_events(logGroupName = self.group, logStreamName = self.stream, logEvents = batch)

			if response.get('rejectedLogEventsInfo'):

				report('have every log accepted by CloudWatch %s/%s' % (self.group, self.stream), response['rejectedLogEventsInfo'])

class GoogleLogging (Buffered):
	'''
	Google Cloud Logging transport - each entry has a jsonPayload with message (the plain line) and payload (the 14 fields)
	'https://www.googleapis.com/auth/logging.write'
	'''

	def __init__ (self, accessToken, project, log = NAME, resource = None, size = 100, interval = 5, limit = 10000):
		'''
		accessToken:str|callable - OAuth2 Bearer Access Token, or a function that returns it (called on every send, for long jobs)
		project:str - Google Cloud project id
		log:str - Log name - default: phynfra
		resource:dict - Monitored resource - default: None ({'type': 'global'})
		size, interval, limit - see Buffered
		Time O(1), Space O(1)
		'''

		if (not callable(accessToken)) and (not isinstance(accessToken, str) or accessToken == ''):

			raise ValueError('accessToken must be a valid Google OAuth2 Access Token, or a function that returns it')

		if not isinstance(project, str) or project == '':

			raise ValueError('project must be a valid Google Cloud project id')

		if not isinstance(log, str) or log == '':

			raise ValueError('log must be a valid log name')

		if resource is not None and not isinstance(resource, dict):

			raise ValueError('resource must be a dict!')

		self.accessToken = accessToken

		self.project = project

		self.log = log

		self.resource = resource or {
			'type': 'global'
		}

		self.endpoint = 'https://logging.googleapis.com'

		super().__init__(size = size, interval = interval, limit = limit)

	def entry (self, log):
		'''
		'''

		return {
			'insertId': log.id,
			'severity': GOOGLE[log.level],
			'timestamp': log.timestamp.isoformat(),
			'jsonPayload': {
				'message': log.toPlain(),
				'payload': json.loads(log.toJson())
			}
		}

	def send (self, entries):
		'''
		entries.write - one request per batch
		Time O(n), Space O(n)
		'''

		accessToken = self.accessToken() if callable(self.accessToken) else self.accessToken

		body = {
			'logName': 'projects/%s/logs/%s' % (self.project, quote(self.log, safe = '')),
			'resource': self.resource,
			'entries': entries
		}

		f = Fetcher('%s/v2/entries:write' % self.endpoint, False)

		response = f.fetch('POST', payload = json.dumps(body, ensure_ascii = False).encode('utf-8'), headers = {
			'Authorization': 'Bearer %s' % accessToken,
			'Content-Type': 'application/json; charset=utf-8'
		})

		if response['ok'] == False:

			raise RuntimeError('Status %s: %s' % (response['status'], response['response']))

class Logger ():
	'''
	Sends each Log to every transport registered, respecting the minimum level of each one
	A failure of a transport is reported on stderr and never reaches who is logging
	Shortcuts for the 8 levels: emerg, alert, crit, error, warning, notice, info, debug
	'''

	def __init__ (self, name = NAME, transports = None, level = 'debug'):
		'''
		name:str - Name used by the shortcuts - default: phynfra
		transports:list - Transports registered with the level below - default: None (Console in plain + File phynfra.log in object)
		level:str - Minimum level of the transports of the constructor - default: debug
		'''

		if not isinstance(name, str) or name == '':

			raise ValueError('name must be a non empty string!')

		if transports is not None and not isinstance(transports, list):

			raise ValueError('transports must be a list of Transport!')

		self.name = name

		self.transports = []

		self.lock = threading.RLock()

		self.closed = False

		if transports is None:

			transports = [
				Console(),
				File()
			]

		for transport in transports:

			self.add(transport, level)

		atexit.register(self.close)

	def add (self, transport, level = 'debug'):
		'''
		Registers a transport with its minimum level
		transport:Transport
		level:str - default: debug (everything)
		'''

		if not isinstance(transport, Transport):

			raise ValueError('transport must be an instance of Transport!')

		if level not in SEVERITIES:

			raise ValueError('level must be one of: %s' % ', '.join(SEVERITIES))

		with self.lock:

			self.transports.append((transport, SEVERITIES.index(level)))

		return self

	def log (self, log):
		'''
		Sends a Log to the transports - returns the Log
		log:Log
		Time O(transports), Space O(1)
		'''

		if not isinstance(log, Log):

			raise ValueError('log must be an instance of Log!')

		severity = SEVERITIES.index(log.level)

		with self.lock:

			for transport, threshold in self.transports:

				if severity > threshold:

					continue

				try:

					transport.write(log)

				except Exception as writeError:

					report('write the log %s by %s' % (log.id, type(transport).__name__), writeError)

		return log

	def __shortcut (self, level, message, payload, error):
		'''
		'''

		log = Log(self.name, level, message)

		if payload is not None:

			log.setPayload(payload)

		if error is not None:

			log.setError(error)

		return self.log(log)

	def emerg (self, message, payload = None, error = None):
		'''
		'''

		return self.__shortcut('emerg', message, payload, error)

	def alert (self, message, payload = None, error = None):
		'''
		'''

		return self.__shortcut('alert', message, payload, error)

	def crit (self, message, payload = None, error = None):
		'''
		'''

		return self.__shortcut('crit', message, payload, error)

	def error (self, message, payload = None, error = None):
		'''
		'''

		return self.__shortcut('error', message, payload, error)

	def warning (self, message, payload = None, error = None):
		'''
		'''

		return self.__shortcut('warning', message, payload, error)

	def notice (self, message, payload = None, error = None):
		'''
		'''

		return self.__shortcut('notice', message, payload, error)

	def info (self, message, payload = None, error = None):
		'''
		'''

		return self.__shortcut('info', message, payload, error)

	def debug (self, message, payload = None, error = None):
		'''
		'''

		return self.__shortcut('debug', message, payload, error)

	def flush (self):
		'''
		Sends what is waiting in the buffered transports - returns True when nothing is left
		'''

		output = True

		with self.lock:

			for transport, threshold in self.transports:

				try:

					if transport.flush() is False:

						output = False

				except Exception as flushError:

					output = False

					report('flush %s' % type(transport).__name__, flushError)

		return output

	def close (self):
		'''
		Sends what is waiting and closes every transport - called automatically when the process ends - safe to call more than once
		'''

		with self.lock:

			if self.closed is True:

				return None

			self.closed = True

			for transport, threshold in self.transports:

				try:

					transport.close()

				except Exception as closeError:

					report('close %s' % type(transport).__name__, closeError)

		return None
