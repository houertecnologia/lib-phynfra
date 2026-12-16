# -*- coding: utf-8 -*-

from phynfra.atomic.http import Fetcher

from datetime import datetime
from urllib.parse import urlencode, quote

import json
import os

class Storage ():
	'''
	Google Cloud Storage - same interface of phynfra.aws.s3.S3
	All methods raise ValueError when some error happens
	'https://www.googleapis.com/auth/devstorage.read_write',
	'https://www.googleapis.com/auth/devstorage.read_only',
	'https://www.googleapis.com/auth/devstorage.full_control'
	'''

	def __init__ (self, accessToken = None):
		'''
		accessToken:str - OAuth2 Bearer Access Token (phynfra.google.authentication.Authentication)
		'''

		if not isinstance(accessToken, str) or accessToken == '':

			raise ValueError('accessToken must be a valid Google OAuth2 Access Token')

		self.accessToken = accessToken

		self.endpoint = 'https://storage.googleapis.com'

	def __fetch (self, verb, url, payload = None, headers = None, raw = False, stream = False, timeout = 60):
		'''
		Authenticated request to Google Cloud Storage through Fetcher
		Time O(1), Space O(response) - or O(block) when raw and stream
		'''

		allHeaders = {
			'Authorization': 'Bearer %s' % self.accessToken
		}

		if headers:

			allHeaders.update(headers)

		f = Fetcher(url, raw)

		return f.fetch(verb, payload = payload, headers = allHeaders, stream = stream, timeout = timeout)

	def __object (self, bucket, keyPrefix):
		'''
		Object resource URL
		Time O(1), Space O(1)
		'''

		return '%s/storage/v1/b/%s/o/%s' % (
			self.endpoint,
			quote(bucket, safe = ''),
			quote(keyPrefix, safe = '')
		)

	def __upload (self, bucket, keyPrefix, payload, public, contentType, contentDisposition):
		'''
		Resumable upload: opens a session with the metadata, then sends the content (bytes or file object) in a stream
		Time O(size), Space O(block) in memory when payload is a file object
		'''

		metadata = {
			'name': keyPrefix
		}

		if contentType:

			metadata['contentType'] = contentType

		if contentDisposition:

			metadata['contentDisposition'] = contentDisposition

		queryParameters = {
			'uploadType': 'resumable'
		}

		if public == True:

			queryParameters['predefinedAcl'] = 'publicRead'

		headers = {
			'Content-Type': 'application/json; charset=UTF-8'
		}

		if contentType:

			headers['X-Upload-Content-Type'] = contentType

		url = '%s/upload/storage/v1/b/%s/o?%s' % (
			self.endpoint,
			quote(bucket, safe = ''),
			urlencode(queryParameters, doseq = True, quote_via = quote)
		)

		session = self.__fetch('POST', url, json.dumps(metadata, ensure_ascii = False).encode('utf-8'), headers)

		if session['ok'] == False:

			raise RuntimeError('Fail to open upload session on Google Cloud Storage (status %s): %s' % (session['status'], session['response']))

		response = self.__fetch('PUT', session['headers']['Location'], payload, timeout = 3600)

		if response['ok'] == False:

			raise RuntimeError('Fail to upload to Google Cloud Storage (status %s): %s' % (response['status'], response['response']))

		return 'https://storage.googleapis.com/%s/%s' % (
			bucket,
			keyPrefix
		)

	def read (self, bucket = None, keyPrefix = None, decoder = 'utf-8'):
		'''
		bucket:str
		keyPrefix:str
		decoder:str - Default utf-8 - Set None to Binary files
		Time O(size), Space O(size) in memory
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid Google Cloud Storage Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to download from Google Cloud Storage')

		try:

			response = self.__fetch('GET', '%s?alt=media' % self.__object(bucket, keyPrefix), stream = True)

			if response['ok'] == False:

				raise RuntimeError('Status %s: %s' % (response['status'], response['response']))

			output = response['response']

			if decoder:

				output = output.decode(decoder)

			return output

		except Exception as readError:

			raise ValueError('Internal error when reading %s/%s from Google Cloud Storage' % (bucket, keyPrefix)) from readError

	def write (self, bucket = None, payload = None, keyPrefix = None, public = False, contentType = None, contentDisposition = None):
		'''
		bucket:str
		payload:str|bytes - Content in memory
		keyPrefix:str
		public:bool - default: False
		contentType:str
		contentDisposition:str
		Time O(size), Space O(size) in memory
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid Google Cloud Storage Bucket')

		if payload is None:

			raise ValueError('Cannot write "nothing" to Google Cloud Storage - Please provide payload')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to write something to Google Cloud Storage')

		if contentType and not isinstance(contentType, str):

			raise ValueError('Content-Type, if provided, must be a valid string')

		if contentDisposition and not isinstance(contentDisposition, str):

			raise ValueError('Content-Disposition, if provided, must be a valid string')

		try:

			if isinstance(payload, str):

				payload = payload.encode('utf-8')

			return self.__upload(bucket, keyPrefix, payload, public, contentType, contentDisposition)

		except Exception as writeError:

			raise ValueError('Internal error when writing %s/%s to Google Cloud Storage' % (bucket, keyPrefix)) from writeError

	def scan (self, bucket = None, keyPrefix = '', maxKeys = None):
		'''
		List objects, paginated - each item in the S3 shape: Key, Size, LastModified, ETag, StorageClass
		bucket:str
		keyPrefix:str - default: empty (root)
		maxKeys:int - Maximum number of objects to return - default: None (all)
		Time O(n), Space O(n) - n = objects listed
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid Google Cloud Storage Bucket')

		if keyPrefix and not isinstance(keyPrefix, str):

			raise ValueError('keyPrefix, if informed, must be a valid path inside a Google Cloud Storage\'s bucket')

		try:

			output = []

			pageToken = None

			while True:

				queryParameters = {
					'prefix': keyPrefix or '',
					'maxResults': 1000
				}

				if maxKeys is not None:

					queryParameters['maxResults'] = min(1000, maxKeys - len(output))

				if pageToken:

					queryParameters['pageToken'] = pageToken

				if queryParameters['maxResults'] <= 0:

					break

				url = '%s/storage/v1/b/%s/o?%s' % (
					self.endpoint,
					quote(bucket, safe = ''),
					urlencode(queryParameters, doseq = True, quote_via = quote)
				)

				response = self.__fetch('GET', url)

				if response['ok'] == False:

					raise RuntimeError('Status %s: %s' % (response['status'], response['response']))

				page = json.loads(response['response'])

				for item in page.get('items', []):

					lastModified = None

					if item.get('updated'):

						try:

							lastModified = datetime.strptime(item['updated'], '%Y-%m-%dT%H:%M:%S.%f%z')

						except ValueError:

							lastModified = datetime.strptime(item['updated'], '%Y-%m-%dT%H:%M:%S%z')

					output.append({
						'Key': item.get('name'),
						'Size': int(item.get('size', 0)),
						'LastModified': lastModified,
						'ETag': item.get('etag'),
						'StorageClass': item.get('storageClass')
					})

				pageToken = page.get('nextPageToken')

				if not pageToken:

					break

			if maxKeys is not None:

				output = output[:maxKeys]

			return output

		except Exception as readError:

			raise ValueError('Internal error when listing %s/%s from Google Cloud Storage' % (bucket, keyPrefix)) from readError

	def exists (self, bucket = None, keyPrefix = None):
		'''
		Check if an object exists - returns True or False
		bucket:str
		keyPrefix:str
		Time O(1), Space O(1)
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid Google Cloud Storage Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to check on Google Cloud Storage')

		try:

			response = self.__fetch('GET', '%s?fields=name' % self.__object(bucket, keyPrefix))

			if response['ok'] == True:

				return True

			if response['status'] == 404:

				return False

			raise RuntimeError('Status %s: %s' % (response['status'], response['response']))

		except Exception as headError:

			raise ValueError('Internal error when checking %s/%s on Google Cloud Storage' % (bucket, keyPrefix)) from headError

	def delete (self, bucket = None, keyPrefix = None):
		'''
		Delete an object - returns True
		bucket:str
		keyPrefix:str
		Time O(1), Space O(1)
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid Google Cloud Storage Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to delete from Google Cloud Storage')

		try:

			response = self.__fetch('DELETE', self.__object(bucket, keyPrefix))

			if response['ok'] == False:

				raise RuntimeError('Status %s: %s' % (response['status'], response['response']))

			return True

		except Exception as deleteError:

			raise ValueError('Internal error when deleting %s/%s from Google Cloud Storage' % (bucket, keyPrefix)) from deleteError

	def copy (self, bucket = None, keyPrefix = None, targetBucket = None, targetKeyPrefix = None):
		'''
		Copy an object, server-side (native rewrite, in rounds for big objects) - content never comes to local machine
		bucket:str - Source bucket
		keyPrefix:str - Source key
		targetBucket:str - Target bucket - default: None (same as source)
		targetKeyPrefix:str - Target key
		Time O(size) on Google side, Space O(1) locally
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid Google Cloud Storage Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to copy from Google Cloud Storage')

		if targetBucket is None:

			targetBucket = bucket

		if not isinstance(targetBucket, str) or targetBucket == '':

			raise ValueError('Target Bucket must be a valid Google Cloud Storage Bucket')

		if not isinstance(targetKeyPrefix, str) or targetKeyPrefix == '':

			raise ValueError('targetKeyPrefix must be a valid path to copy to Google Cloud Storage')

		try:

			rewriteToken = None

			while True:

				url = '%s/rewriteTo/b/%s/o/%s' % (
					self.__object(bucket, keyPrefix),
					quote(targetBucket, safe = ''),
					quote(targetKeyPrefix, safe = '')
				)

				if rewriteToken:

					url = '%s?%s' % (url, urlencode({
						'rewriteToken': rewriteToken
					}, doseq = True, quote_via = quote))

				response = self.__fetch('POST', url, headers = {
					'Content-Length': '0'
				}, timeout = 300)

				if response['ok'] == False:

					raise RuntimeError('Status %s: %s' % (response['status'], response['response']))

				rewrite = json.loads(response['response'])

				if rewrite.get('done', True) == True:

					break

				rewriteToken = rewrite.get('rewriteToken')

			return 'https://storage.googleapis.com/%s/%s' % (
				targetBucket,
				targetKeyPrefix
			)

		except Exception as copyError:

			raise ValueError('Internal error when copying %s/%s to %s/%s on Google Cloud Storage' % (bucket, keyPrefix, targetBucket, targetKeyPrefix)) from copyError

	def move (self, bucket = None, keyPrefix = None, targetBucket = None, targetKeyPrefix = None):
		'''
		Move an object: copy + delete (source is deleted only after a successful copy)
		bucket:str - Source bucket
		keyPrefix:str - Source key
		targetBucket:str - Target bucket - default: None (same as source)
		targetKeyPrefix:str - Target key
		Time O(size) on Google side, Space O(1) locally
		'''

		if (targetBucket is None or targetBucket == bucket) and (targetKeyPrefix == keyPrefix):

			raise ValueError('Cannot move an object to itself')

		output = self.copy(bucket, keyPrefix, targetBucket, targetKeyPrefix)

		self.delete(bucket, keyPrefix)

		return output

	def download (self, bucket = None, keyPrefix = None, path = None):
		'''
		Download an object to a file on disk, in a stream - returns the local full path
		bucket:str
		keyPrefix:str
		path:str - Local full path of the file
		Time O(size), Space O(block) in memory
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid Google Cloud Storage Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to download from Google Cloud Storage')

		if not isinstance(path, str) or path == '':

			raise ValueError('path must be a valid local file path')

		try:

			fullpath = os.path.abspath(os.path.expanduser(path))

			os.makedirs(os.path.dirname(fullpath), exist_ok = True)

			response = self.__fetch('GET', '%s?alt=media' % self.__object(bucket, keyPrefix), raw = True, stream = True, timeout = 300)

			try:

				if not str(response.status_code).startswith('2'):

					raise RuntimeError('Status %s: %s' % (response.status_code, response.text))

				with open(fullpath, 'wb') as output:

					for block in response.iter_content(chunk_size = 1048576):

						output.write(block)

			finally:

				response.close()

			return fullpath

		except Exception as downloadError:

			raise ValueError('Internal error when downloading %s/%s from Google Cloud Storage to %s' % (bucket, keyPrefix, path)) from downloadError

	def upload (self, path = None, bucket = None, keyPrefix = None, public = False, contentType = None, contentDisposition = None):
		'''
		Upload a file on disk to an object, in a stream (resumable upload session)
		path:str - Local full path of the file
		bucket:str
		keyPrefix:str
		public:bool - default: False
		contentType:str
		contentDisposition:str
		Time O(size), Space O(block) in memory
		'''

		if not isinstance(path, str) or path == '':

			raise ValueError('path must be a valid local file path')

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid Google Cloud Storage Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to upload something to Google Cloud Storage')

		if contentType and not isinstance(contentType, str):

			raise ValueError('Content-Type, if provided, must be a valid string')

		if contentDisposition and not isinstance(contentDisposition, str):

			raise ValueError('Content-Disposition, if provided, must be a valid string')

		fullpath = os.path.abspath(os.path.expanduser(path))

		if not os.path.isfile(fullpath):

			raise ValueError('path must be an existing local file: %s' % fullpath)

		try:

			with open(fullpath, 'rb') as payload:

				return self.__upload(bucket, keyPrefix, payload, public, contentType, contentDisposition)

		except Exception as uploadError:

			raise ValueError('Internal error when uploading %s to %s/%s on Google Cloud Storage' % (path, bucket, keyPrefix)) from uploadError
