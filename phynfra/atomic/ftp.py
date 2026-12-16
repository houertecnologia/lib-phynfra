# -*- coding: utf-8 -*-

import base64
import hashlib
import io
import os
import stat
import tempfile

import paramiko

from ftplib import FTP, FTP_TLS
from urllib.parse import urlparse

from phynfra.aws.s3 import S3
from phynfra.google.storage import Storage

class Ftp ():
	'''
	FTP, FTPS and SFTP manager - one interface for the three protocols
	download, upload and sync - the other side can be a local path, a S3 URI (s3:// or s3a://) or a Google Cloud Storage URI (gs://)
	'''

	PROTOCOLS = (
		'ftp',
		'ftps',
		'sftp'
	)

	DIRECTIONS = (
		'download',
		'upload'
	)

	def __init__ (self, host: str, user: str = None, password: str = None, port: int = None, secure: bool = False, timeout: int = 60, protocol: str = 'ftp', key: str = None, passphrase: str = None, fingerprint: str = None, credentials: dict = None):
		'''
		host:str - Server hostname
		user:str - Username
		password:str - Password
		port:int - Port - default: None (21 for ftp and ftps, 22 for sftp)
		secure:bool - Same as protocol = 'ftps' when True - default: False
		timeout:int - Connection timeout in seconds (default 60)
		protocol:str - ftp, ftps or sftp - default: ftp
		key:str - sftp: private key, as a file path or as its content - default: None
		passphrase:str - sftp: passphrase of the private key - default: None
		fingerprint:str - sftp: SHA256 fingerprint of the server key (SHA256:...) - refused when different - default: None (any server is accepted)
		credentials:dict - Used when the other side is a URI - s3://: region, accessKey, secretKey | gs://: accessToken - default: None
		Time O(1), Space O(1)
		'''

		if (not host) or (not isinstance(host, str)) or (not host.strip()):

			raise ValueError('host must be a non-empty string!')

		if secure is True and protocol == 'ftp':

			protocol = 'ftps'

		if protocol not in self.PROTOCOLS:

			raise ValueError('protocol must be one of: %s' % ', '.join(self.PROTOCOLS))

		if credentials is None:

			credentials = {}

		if not isinstance(credentials, dict):

			raise ValueError('credentials must be a dict!')

		if port is None:

			port = 22 if protocol == 'sftp' else 21

		self._protocol = protocol

		self._credentials = credentials

		self._client = None

		self._transport = None

		try:

			if protocol == 'sftp':

				self.__connect(host.strip(), port, user, password, key, passphrase, fingerprint, timeout)

				return

			if protocol == 'ftps':

				self._client = FTP_TLS(timeout = timeout)

			else:

				self._client = FTP(timeout = timeout)

			self._client.connect(host = host.strip(), port = port, timeout = timeout)

			if user and password:

				self._client.login(user = user, passwd = password)

			elif user:

				self._client.login(user = user)

			else:

				self._client.login()

			if protocol == 'ftps':

				self._client.prot_p()

		except Exception as connError:

			self.close()

			raise ConnectionError('Failed to connect or authenticate to %s host %s:%s' % (protocol.upper(), host, port)) from connError

	def __connect (self, host, port, user, password, key, passphrase, fingerprint, timeout):
		'''
		SFTP connection - checks the server fingerprint, then authenticates by private key or by password
		Time O(1), Space O(1)
		'''

		privateKey = None

		if key:

			content = key

			if os.path.isfile(os.path.expanduser(key)):

				with open(os.path.expanduser(key), 'r') as fileHandler:

					content = fileHandler.read()

			for keyClass in (paramiko.Ed25519Key, paramiko.ECDSAKey, paramiko.RSAKey):

				try:

					privateKey = keyClass.from_private_key(io.StringIO(content), password = passphrase)

					break

				except Exception:

					continue

			if privateKey is None:

				raise ValueError('key is not a valid private key, or the passphrase is wrong!')

		self._transport = paramiko.Transport((host, port))

		self._transport.banner_timeout = timeout

		self._transport.auth_timeout = timeout

		self._transport.start_client(timeout = timeout)

		if fingerprint:

			serverKey = self._transport.get_remote_server_key()

			found = 'SHA256:%s' % base64.b64encode(hashlib.sha256(serverKey.asbytes()).digest()).decode('ascii').rstrip('=')

			expected = fingerprint.strip().rstrip('=')

			if not expected.startswith('SHA256:'):

				expected = 'SHA256:%s' % expected

			if found != expected:

				raise ValueError('Server fingerprint is %s - expected %s' % (found, expected))

		if privateKey is not None:

			self._transport.auth_publickey(user, privateKey)

		else:

			self._transport.auth_password(user, password)

		self._client = paramiko.SFTPClient.from_transport(self._transport)

		self._client.get_channel().settimeout(timeout)

	def __s3 (self, uri):
		'''
		S3 client built from the credentials
		Time O(1), Space O(1)
		'''

		for name in ('region', 'accessKey', 'secretKey'):

			if not isinstance(self._credentials.get(name), str) or self._credentials.get(name) == '':

				raise ValueError('credentials must have region, accessKey and secretKey to use the S3 URI: %s' % uri)

		return S3(
			region = self._credentials['region'],
			accessKey = self._credentials['accessKey'],
			secretKey = self._credentials['secretKey']
		)

	def __storage (self, uri):
		'''
		Google Cloud Storage client built from the credentials
		Time O(1), Space O(1)
		'''

		if not isinstance(self._credentials.get('accessToken'), str) or self._credentials.get('accessToken') == '':

			raise ValueError('credentials must have accessToken to use the Google Cloud Storage URI: %s' % uri)

		return Storage(
			accessToken = self._credentials['accessToken']
		)

	def __store (self, uri):
		'''
		Object storage client of a URI (S3 or Google Cloud Storage) - None when it is a local path
		Time O(1), Space O(1)
		'''

		if uri.startswith(('s3://', 's3a://')):

			return self.__s3(uri)

		if uri.startswith('gs://'):

			return self.__storage(uri)

		return None

	def __local (self, path):
		'''
		Full local path - file:// accepted
		Time O(1), Space O(1)
		'''

		if path.startswith('file://'):

			path = urlparse(path).path

		return os.path.abspath(os.path.expanduser(path))

	def __list (self, remotePath):
		'''
		Files of a remote directory (not recursive) - dict name: size (-1 when unknown)
		Time O(n), Space O(n) - n = entries of the directory
		'''

		output = {}

		if self._protocol == 'sftp':

			for entry in self._client.listdir_attr(remotePath):

				if stat.S_ISREG(entry.st_mode):

					output[entry.filename] = entry.st_size

			return output

		try:

			for entryName, facts in self._client.mlsd(remotePath):

				if facts.get('type') == 'file':

					output[entryName] = int(facts.get('size', -1))

		except Exception:

			output = {}

			for item in self._client.nlst(remotePath):

				entryName = os.path.basename(item)

				try:

					output[entryName] = self._client.size('%s/%s' % (remotePath, entryName))

				except Exception:

					output[entryName] = -1

		return output

	def __files (self, path):
		'''
		Files of the other side directory (not recursive) - dict name: size
		Time O(n), Space O(n) - n = entries of the directory or objects under the prefix
		'''

		store = self.__store(path)

		output = {}

		if store is None:

			folder = self.__local(path)

			if os.path.isdir(folder):

				for entry in os.scandir(folder):

					if entry.is_file():

						output[entry.name] = entry.stat().st_size

			return output

		parsed = urlparse(path)

		prefix = parsed.path.strip('/')

		if prefix:

			prefix = prefix + '/'

		for item in store.scan(bucket = parsed.netloc, keyPrefix = prefix):

			name = item['Key'][len(prefix):]

			if name and '/' not in name:

				output[name] = item['Size']

		return output

	def __get (self, remotePath, localPath):
		'''
		Remote file to a local file, in blocks
		Time O(size), Space O(block)
		'''

		if self._protocol == 'sftp':

			self._client.get(remotePath, localPath)

			return

		with open(localPath, 'wb') as fileHandler:

			self._client.retrbinary('RETR %s' % remotePath, fileHandler.write)

	def __put (self, localPath, remotePath):
		'''
		Local file to a remote file, in blocks
		Time O(size), Space O(block)
		'''

		if self._protocol == 'sftp':

			self._client.put(localPath, remotePath)

			return

		with open(localPath, 'rb') as fileHandler:

			self._client.storbinary('STOR %s' % remotePath, fileHandler)

	def download (self, remotePath: str, target: str = None) -> str:
		'''
		Downloads a remote file - returns the target
		remotePath:str - Path of the remote file
		target:str - Local path, S3 URI or Google Cloud Storage URI - default: None (a new temporary file)
		Time O(size), Space O(block) - a S3 or Google Cloud Storage target goes through a temporary file on disk
		'''

		if (not remotePath) or (not isinstance(remotePath, str)) or (not remotePath.strip()):

			raise ValueError('remotePath must be a non-empty string!')

		if target is not None and ((not isinstance(target, str)) or (not target.strip())):

			raise ValueError('target must be a local path, a S3 URI or a Google Cloud Storage URI!')

		remotePath = remotePath.strip()

		store = self.__store(target) if target else None

		try:

			if target and store is None:

				targetPath = self.__local(target)

				os.makedirs(os.path.dirname(targetPath), exist_ok = True)

				self.__get(remotePath, targetPath)

				return targetPath

			suffix = os.path.splitext(os.path.basename(remotePath))[1]

			with tempfile.NamedTemporaryFile(delete = False, suffix = suffix) as tempHandler:

				tempPath = os.path.abspath(tempHandler.name)

			try:

				self.__get(remotePath, tempPath)

				if store is None:

					return tempPath

				parsed = urlparse(target)

				store.upload(path = tempPath, bucket = parsed.netloc, keyPrefix = parsed.path.lstrip('/'))

			except Exception:

				os.remove(tempPath)

				raise

			os.remove(tempPath)

			return target

		except Exception as downloadError:

			raise RuntimeError('Failed to download %s from %s' % (remotePath, self._protocol.upper())) from downloadError

	def upload (self, source: str, remotePath: str) -> str:
		'''
		Uploads a file to the server - returns the remote path
		source:str - Local path, S3 URI or Google Cloud Storage URI
		remotePath:str - Path of the remote file
		Time O(size), Space O(block) - a S3 or Google Cloud Storage source goes through a temporary file on disk
		'''

		if (not source) or (not isinstance(source, str)) or (not source.strip()):

			raise ValueError('source must be a local path, a S3 URI or a Google Cloud Storage URI!')

		if (not remotePath) or (not isinstance(remotePath, str)) or (not remotePath.strip()):

			raise ValueError('remotePath must be a non-empty string!')

		remotePath = remotePath.strip()

		store = self.__store(source)

		try:

			if store is None:

				self.__put(self.__local(source), remotePath)

				return remotePath

			with tempfile.NamedTemporaryFile(delete = False) as tempHandler:

				tempPath = os.path.abspath(tempHandler.name)

			try:

				parsed = urlparse(source)

				store.download(bucket = parsed.netloc, keyPrefix = parsed.path.lstrip('/'), path = tempPath)

				self.__put(tempPath, remotePath)

			finally:

				os.remove(tempPath)

			return remotePath

		except Exception as uploadError:

			raise RuntimeError('Failed to upload %s to %s' % (source, self._protocol.upper())) from uploadError

	def sync (self, remotePath: str, path: str, direction: str = 'download') -> list:
		'''
		Synchronizes the files of a remote directory with a directory on the other side (not recursive)
		Only new files or files with a different size are sent - returns the list of the file names sent
		remotePath:str - Remote directory
		path:str - Local directory, S3 URI or Google Cloud Storage URI
		direction:str - download (server to path) or upload (path to server) - default: download
		Time O(n + bytes sent), Space O(n) - n = files on both sides
		'''

		if (not remotePath) or (not isinstance(remotePath, str)) or (not remotePath.strip()):

			raise ValueError('remotePath must be a non-empty string!')

		if (not path) or (not isinstance(path, str)) or (not path.strip()):

			raise ValueError('path must be a local directory, a S3 URI or a Google Cloud Storage URI!')

		if direction not in self.DIRECTIONS:

			raise ValueError('direction must be one of: %s' % ', '.join(self.DIRECTIONS))

		remotePath = remotePath.strip().rstrip('/') or '/'

		path = path.strip().rstrip('/')

		self.__store(path)

		try:

			remoteFiles = self.__list(remotePath)

			otherFiles = self.__files(path)

			origin = remoteFiles if direction == 'download' else otherFiles

			destination = otherFiles if direction == 'download' else remoteFiles

			syncedFiles = []

			for name in sorted(origin):

				if name in destination and origin[name] != -1 and destination[name] == origin[name]:

					continue

				remoteFile = '%s/%s' % (remotePath.rstrip('/'), name)

				otherFile = '%s/%s' % (path, name)

				if direction == 'download':

					self.download(remoteFile, otherFile)

				else:

					self.upload(otherFile, remoteFile)

				syncedFiles.append(name)

			return syncedFiles

		except Exception as syncError:

			raise RuntimeError('Internal error during %s synchronization between %s and %s' % (self._protocol.upper(), remotePath, path)) from syncError

	def close (self) -> None:
		'''
		Safely closes the connection
		Time O(1), Space O(1)
		'''

		try:

			if self._client:

				if self._protocol == 'sftp':

					self._client.close()

				else:

					self._client.quit()

		except Exception:

			try:

				self._client.close()

			except Exception:

				pass

		try:

			if self._transport:

				self._transport.close()

		except Exception:

			pass

		self._client = None

		self._transport = None
