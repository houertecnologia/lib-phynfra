# -*- coding: utf-8 -*-

import asyncio
import threading

import aiohttp
import requests

TIMEOUT = 30
VERIFY = True
STREAM = False

'''
Status retried by Fetcher.all - too many requests and server errors
'''
RETRY = (
	429,
	500,
	502,
	503,
	504
)

class Fetcher ():
	'''
	'''

	def __init__ (self, url = None, raw = False):
		'''
		url:str - URL
		raw:bool - Returns raw response or chopped one
		'''

		if not isinstance(url, str) or url == '':

			raise ValueError('URL must be a valid url string')

		self.url = url

		self.raw = raw

	def update (self, url = None, raw = False):
		'''
		url:str - URL
		raw:bool - Returns raw response or chopped one
		'''

		if url != None and (not isinstance(url, str) or url == ''):

			raise ValueError('URL must be a valid url string')

		else:

			self.url = url

		if raw != None and (not isinstance(raw, bool)):

			raise ValueError('RAW must be a valid boolean')

		else:

			self.raw = raw

	def fetch (self, verb = None, payload = None, headers = None, cookies = None, auth = None, stream = STREAM, timeout = TIMEOUT, verify = VERIFY):
		'''
		'''

		if not isinstance(verb, str) or verb == '':

			raise ValueError('VERB must be a valid HTTP Verb (GET, POST, PUT, PATCH, DELETE, OPTIONS...)')

		if headers and not isinstance(headers, dict):

			raise ValueError('If HEADERS are provided, must be a dict - key:value')

		if cookies and not isinstance(cookies, dict):

			raise ValueError('If COOKIES are provided, must be a dict - key:value')

		response = None

		caller = None

		try:

			caller = getattr(requests, verb.lower())

		except Exception as verbError:

			raise ValueError('%s is not a function in requests. Please, check HTTP verb' % verb) from verbError

		try:

			kwargs = {
				'stream': stream,
				'timeout': timeout,
				'verify': verify
			}

			if payload:

				kwargs['data'] = payload

			if headers:

				kwargs['headers'] = headers

			if cookies:

				kwargs['cookies'] = cookies

			if auth:

				kwargs['auth'] = auth

			response = caller(self.url, **kwargs)

			return response if self.raw == True else {
				'response': response.text if stream == False else response.content,
				'status': response.status_code,
				'headers': response.headers,
				'ok': str(response.status_code).startswith('2')
			}

		except Exception as requestError:

			raise ValueError('Request to %s by %s raised an internal error' % (self.url, verb)) from requestError

	@staticmethod
	def all (batch = None, concurrency = 10, retries = 0):
		'''
		Fires many requests at the same time (aiohttp inside; who calls stays synchronous) - returns a list in the same order of the batch
		Each position: response, status, headers, ok, error - a request that fails does not stop the others (ok False, status None, error with the cause)
		batch:list - dicts with url and verb, and optionally payload, headers, cookies, auth (user, password), stream, timeout, verify - same meaning of fetch
		concurrency:int - Maximum requests in flight - default: 10
		retries:int - New attempts for connection failures and status 429, 500, 502, 503, 504, waiting 0.5s, 1s, 2s... (30s at most) - default: 0
		Time O(n / concurrency) in latency, Space O(n) responses
		'''

		if not isinstance(batch, list):

			raise ValueError('batch must be a list of dicts with url and verb')

		for item in batch:

			if not isinstance(item, dict):

				raise ValueError('batch must be a list of dicts with url and verb')

			if not isinstance(item.get('url'), str) or item.get('url') == '':

				raise ValueError('URL must be a valid url string')

			if not isinstance(item.get('verb'), str) or item.get('verb') == '':

				raise ValueError('VERB must be a valid HTTP Verb (GET, POST, PUT, PATCH, DELETE, OPTIONS...)')

			if item.get('headers') and not isinstance(item.get('headers'), dict):

				raise ValueError('If HEADERS are provided, must be a dict - key:value')

			if item.get('cookies') and not isinstance(item.get('cookies'), dict):

				raise ValueError('If COOKIES are provided, must be a dict - key:value')

		if isinstance(concurrency, bool) or (not isinstance(concurrency, int)) or concurrency < 1:

			raise ValueError('concurrency must be an integer starting at 1')

		if isinstance(retries, bool) or (not isinstance(retries, int)) or retries < 0:

			raise ValueError('retries must be an integer starting at 0')

		if len(batch) == 0:

			return []

		async def one (session, semaphore, item):

			output = None

			for attempt in range(retries + 1):

				try:

					kwargs = {
						'timeout': aiohttp.ClientTimeout(total = item.get('timeout', TIMEOUT))
					}

					if item.get('verify', VERIFY) is False:

						kwargs['ssl'] = False

					if item.get('payload'):

						kwargs['data'] = item['payload']

					if item.get('headers'):

						kwargs['headers'] = item['headers']

					if item.get('cookies'):

						kwargs['cookies'] = item['cookies']

					if item.get('auth'):

						kwargs['auth'] = aiohttp.BasicAuth(*item['auth'])

					async with semaphore:

						async with session.request(item['verb'].upper(), item['url'], **kwargs) as response:

							content = await response.read()

							output = {
								'response': content if item.get('stream', STREAM) else await response.text(errors = 'replace'),
								'status': response.status,
								'headers': dict(response.headers),
								'ok': str(response.status).startswith('2'),
								'error': None
							}

					if output['status'] not in RETRY:

						return output

				except Exception as requestError:

					output = {
						'response': None,
						'status': None,
						'headers': {},
						'ok': False,
						'error': '%s: %s' % (type(requestError).__name__, requestError)
					}

				if attempt < retries:

					await asyncio.sleep(min(0.5 * (2 ** attempt), 30))

			return output

		async def run ():

			semaphore = asyncio.Semaphore(concurrency)

			async with aiohttp.ClientSession(connector = aiohttp.TCPConnector(limit = concurrency)) as session:

				return await asyncio.gather(*[one(session, semaphore, item) for item in batch])

		try:

			asyncio.get_running_loop()

		except RuntimeError:

			return asyncio.run(run())

		# Already inside an event loop (a notebook, an async job): run in another thread, with its own loop

		box = {}

		def target ():

			try:

				box['output'] = asyncio.run(run())

			except Exception as runError:

				box['error'] = runError

		worker = threading.Thread(target = target)

		worker.start()

		worker.join()

		if 'error' in box:

			raise ValueError('Internal error running the batch of requests') from box['error']

		return box['output']
