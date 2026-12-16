# -*- coding: utf-8 -*-

import os

import boto3

from botocore.config import Config
from botocore.exceptions import ClientError

class S3:
	'''
	'''

	def __init__ (self, region = None, accessKey = None, secretKey = None):
		'''
		'''

		if not isinstance(region, str) or region == '':

			raise ValueError('Region must be a valid AWS Region string')

		if not isinstance(accessKey, str) or accessKey == '':

			raise ValueError('AWS Access Key ID must be a valid AWS Access Key')

		if not isinstance(secretKey, str) or secretKey == '':

			raise ValueError('AWS Secret Access Key must be a valid AWS Secret Access Key')

		try:

			self.client = boto3.client('s3', region_name = region, aws_access_key_id = accessKey, aws_secret_access_key = secretKey, config = Config(signature_version = 's3v4'))

		except Exception as botoError:

			raise ValueError('Internal error initializating S3 Boto Client') from botoError

	def read (self, bucket = None, keyPrefix = None, decoder = 'utf-8'):
		'''
		bucket:str
		keyPrefix:str
		decoder:str - Default utf-8 - Set None to Binary files
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid AWS S3 Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to download from S3')

		try:

			response = self.client.get_object(Bucket = bucket, Key = keyPrefix)

			if response:

				output = response['Body'].read()

				if decoder:

					output = output.decode(decoder)

				return output

			else:

				return None

		except Exception as readError:

			errorcode = getattr(readError, 'response', {}).get('Error', {}).get('Code', '***')

			raise ValueError('Internal error when reading %s/%s from S3. Error code: %s' % (bucket, keyPrefix, errorcode)) from readError

	def write (self, bucket = None, payload = None, keyPrefix = None, public = False, contentType = None, contentDisposition = None):
		'''
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid AWS S3 Bucket')

		if payload is None:

			raise ValueError('Cannot write "nothing" to S3 - Please provide payload')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to write something to S3')

		if contentType and not isinstance(contentType, str):

			raise ValueError('Content-Type, if provided, must be a valid string')

		if contentDisposition and not isinstance(contentDisposition, str):

			raise ValueError('Content-Disposition, if provided, must be a valid string')

		try:

			kwargs = {
				'Body': payload,
				'Bucket': bucket,
				'Key': keyPrefix
			}

			if public == True:

				kwargs['ACL'] = 'public-read'

			if contentType:

				kwargs['ContentType'] = contentType

			if contentDisposition:

				kwargs['ContentDisposition'] = contentDisposition

			self.client.put_object(**kwargs)

			return 'https://%s.s3.amazonaws.com/%s' % (
				bucket,
				keyPrefix
			)

		except Exception as botoError:

			raise ValueError('Internal error initializating S3 Boto Client') from botoError

	def scan (self, bucket = None, keyPrefix = '', maxKeys = None):
		'''
		List objects, paginated (no 1000 keys limit)
		bucket:str
		keyPrefix:str - default: empty (root)
		maxKeys:int - Maximum number of objects to return - default: None (all)
		Time O(n), Space O(n) - n = objects listed
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid AWS S3 Bucket')

		if keyPrefix and not isinstance(keyPrefix, str):

			raise ValueError('keyPrefix, if informed, must be a valid path inside a S3\'s bucket')

		try:

			paginator = self.client.get_paginator('list_objects_v2')

			pages = paginator.paginate(Bucket = bucket, Prefix = keyPrefix or '', PaginationConfig = {
				'MaxItems': maxKeys
			})

			output = []

			for page in pages:

				output.extend(page.get('Contents', []))

			return output

		except Exception as readError:

			raise ValueError('Internal error when listing %s%s from S3.' % (bucket, keyPrefix)) from readError

	def presignedurl (self, bucket = None, keyPrefix = None, expiration = 604800):
		'''
		bucket:str
		keyPrefix:str
		decoder:str - Default utf-8 - Set None to Binary files
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid AWS S3 Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to download from S3')

		try:

			response = self.client.generate_presigned_url('get_object', ExpiresIn = expiration, Params = {
				'Bucket': bucket,
				'Key': keyPrefix
			})

			return response

		except Exception as generateError:

			raise ValueError('Internal error when generatin pre-signed url %s/%s from S3' % (bucket, keyPrefix)) from generateError

	def exists (self, bucket = None, keyPrefix = None):
		'''
		Check if an object exists - returns True or False
		bucket:str
		keyPrefix:str
		Time O(1), Space O(1)
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid AWS S3 Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to check on S3')

		try:

			self.client.head_object(Bucket = bucket, Key = keyPrefix)

			return True

		except ClientError as headError:

			errorcode = headError.response.get('Error', {}).get('Code', '***')

			if errorcode in ['404', 'NoSuchKey', 'NotFound']:

				return False

			raise ValueError('Internal error when checking %s/%s on S3. Error code: %s' % (bucket, keyPrefix, errorcode)) from headError

		except Exception as headError:

			raise ValueError('Internal error when checking %s/%s on S3' % (bucket, keyPrefix)) from headError

	def delete (self, bucket = None, keyPrefix = None):
		'''
		Delete an object - returns True
		bucket:str
		keyPrefix:str
		Time O(1), Space O(1)
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid AWS S3 Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to delete from S3')

		try:

			self.client.delete_object(Bucket = bucket, Key = keyPrefix)

			return True

		except Exception as deleteError:

			raise ValueError('Internal error when deleting %s/%s from S3' % (bucket, keyPrefix)) from deleteError

	def copy (self, bucket = None, keyPrefix = None, targetBucket = None, targetKeyPrefix = None):
		'''
		Copy an object, server-side (S3 native copy, multipart for big objects) - content never comes to local machine
		bucket:str - Source bucket
		keyPrefix:str - Source key
		targetBucket:str - Target bucket - default: None (same as source)
		targetKeyPrefix:str - Target key
		Time O(size) on S3 side, Space O(1) locally
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid AWS S3 Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to copy from S3')

		if targetBucket is None:

			targetBucket = bucket

		if not isinstance(targetBucket, str) or targetBucket == '':

			raise ValueError('Target Bucket must be a valid AWS S3 Bucket')

		if not isinstance(targetKeyPrefix, str) or targetKeyPrefix == '':

			raise ValueError('targetKeyPrefix must be a valid path to copy to S3')

		try:

			source = {
				'Bucket': bucket,
				'Key': keyPrefix
			}

			self.client.copy(source, targetBucket, targetKeyPrefix)

			return 'https://%s.s3.amazonaws.com/%s' % (
				targetBucket,
				targetKeyPrefix
			)

		except Exception as copyError:

			raise ValueError('Internal error when copying %s/%s to %s/%s on S3' % (bucket, keyPrefix, targetBucket, targetKeyPrefix)) from copyError

	def move (self, bucket = None, keyPrefix = None, targetBucket = None, targetKeyPrefix = None):
		'''
		Move an object: copy + delete (source is deleted only after a successful copy)
		bucket:str - Source bucket
		keyPrefix:str - Source key
		targetBucket:str - Target bucket - default: None (same as source)
		targetKeyPrefix:str - Target key
		Time O(size) on S3 side, Space O(1) locally
		'''

		output = self.copy(bucket, keyPrefix, targetBucket, targetKeyPrefix)

		self.delete(bucket, keyPrefix)

		return output

	def download (self, bucket = None, keyPrefix = None, path = None):
		'''
		Download an object to a file on disk (boto3 native: stream + multipart) - returns the local full path
		bucket:str
		keyPrefix:str
		path:str - Local full path of the file
		Time O(size), Space O(block) in memory
		'''

		if not isinstance(bucket, str) or bucket == '':

			raise ValueError('Bucket must be a valid AWS S3 Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to download from S3')

		if not isinstance(path, str) or path == '':

			raise ValueError('path must be a valid local file path')

		try:

			fullpath = os.path.abspath(os.path.expanduser(path))

			os.makedirs(os.path.dirname(fullpath), exist_ok = True)

			self.client.download_file(bucket, keyPrefix, fullpath)

			return fullpath

		except Exception as downloadError:

			raise ValueError('Internal error when downloading %s/%s from S3 to %s' % (bucket, keyPrefix, path)) from downloadError

	def upload (self, path = None, bucket = None, keyPrefix = None, public = False, contentType = None, contentDisposition = None):
		'''
		Upload a file on disk to an object (boto3 native: stream + multipart)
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

			raise ValueError('Bucket must be a valid AWS S3 Bucket')

		if not isinstance(keyPrefix, str) or keyPrefix == '':

			raise ValueError('keyPrefix must be a valid path to upload something to S3')

		if contentType and not isinstance(contentType, str):

			raise ValueError('Content-Type, if provided, must be a valid string')

		if contentDisposition and not isinstance(contentDisposition, str):

			raise ValueError('Content-Disposition, if provided, must be a valid string')

		fullpath = os.path.abspath(os.path.expanduser(path))

		if not os.path.isfile(fullpath):

			raise ValueError('path must be an existing local file: %s' % fullpath)

		try:

			extraArgs = {}

			if public == True:

				extraArgs['ACL'] = 'public-read'

			if contentType:

				extraArgs['ContentType'] = contentType

			if contentDisposition:

				extraArgs['ContentDisposition'] = contentDisposition

			self.client.upload_file(fullpath, bucket, keyPrefix, ExtraArgs = extraArgs)

			return 'https://%s.s3.amazonaws.com/%s' % (
				bucket,
				keyPrefix
			)

		except Exception as uploadError:

			raise ValueError('Internal error when uploading %s to %s/%s on S3' % (path, bucket, keyPrefix)) from uploadError
