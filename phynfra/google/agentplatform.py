# -*- coding: utf-8 -*-

from phynfra.atomic.http import Fetcher

from urllib.parse import urlencode, quote

import json

class AgentPlatform ():
	'''
	Google Gemini Enterprise Agent Platform (former Vertex AI) - same interface of phynfra.aws.bedrock.Bedrock
	Lists the models, sends a prompt to the chosen model and returns the answer - raw gives the whole provider response
	All methods raise ValueError when some error happens
	'https://www.googleapis.com/auth/cloud-platform'
	'''

	def __init__ (self, accessToken = None, project = None, location = 'global', publisher = 'google'):
		'''
		accessToken:str - OAuth2 Bearer Access Token (phynfra.google.authentication.Authentication)
		project:str - Google Cloud project id
		location:str - Region of the models - default: global
		publisher:str - Default publisher of the models - default: google
		Time O(1), Space O(1)
		'''

		if not isinstance(accessToken, str) or accessToken == '':

			raise ValueError('accessToken must be a valid Google OAuth2 Access Token')

		if not isinstance(project, str) or project == '':

			raise ValueError('project must be a valid Google Cloud project id')

		if not isinstance(location, str) or location == '':

			raise ValueError('location must be a valid Google Cloud location')

		if not isinstance(publisher, str) or publisher == '':

			raise ValueError('publisher must be a valid model publisher')

		self.accessToken = accessToken

		self.project = project

		self.location = location

		self.publisher = publisher

		self.endpoint = 'https://aiplatform.googleapis.com'

		if location != 'global':

			self.endpoint = 'https://%s-aiplatform.googleapis.com' % location

	def __fetch (self, verb, url, payload = None, timeout = 300):
		'''
		Authenticated request to the Agent Platform through Fetcher - returns the decoded JSON
		Time O(1), Space O(response)
		'''

		headers = {
			'Authorization': 'Bearer %s' % self.accessToken,
			'x-goog-user-project': self.project
		}

		if payload is not None:

			headers['Content-Type'] = 'application/json; charset=utf-8'

		f = Fetcher(url, False)

		response = f.fetch(verb, payload = payload, headers = headers, timeout = timeout)

		if response['ok'] == False:

			code = response['status']

			message = response['response']

			try:

				error = json.loads(response['response']).get('error', {})

				code = error.get('status', code)

				message = error.get('message', message)

			except Exception:

				pass

			raise RuntimeError('%s: %s' % (code, message))

		return json.loads(response['response'])

	def models (self, provider = None):
		'''
		List the models of a publisher, paginated - each item: id, name, provider, raw
		provider:str - Publisher of the models - default: None (publisher of the constructor)
		Time O(n), Space O(n) - n = models listed
		'''

		if provider is None:

			provider = self.publisher

		if not isinstance(provider, str) or provider == '':

			raise ValueError('provider must be a valid model publisher')

		try:

			output = []

			pageToken = None

			while True:

				queryParameters = {
					'pageSize': 100
				}

				if pageToken:

					queryParameters['pageToken'] = pageToken

				url = '%s/v1beta1/publishers/%s/models?%s' % (
					self.endpoint,
					quote(provider, safe = ''),
					urlencode(queryParameters, doseq = True, quote_via = quote)
				)

				page = self.__fetch('GET', url)

				for item in page.get('publisherModels', []):

					name = item.get('name') or ''

					output.append({
						'id': name.split('/')[-1],
						'name': name,
						'provider': provider,
						'raw': item
					})

				pageToken = page.get('nextPageToken')

				if not pageToken:

					break

			return output

		except Exception as listError:

			raise ValueError('Internal error when listing the models of %s from Google Agent Platform: %s' % (provider, listError)) from listError

	def prompt (self, model = None, text = None, system = None, temperature = None, maxTokens = None, arguments = None):
		'''
		Sends a prompt to a model and returns: text, model, inputTokens, outputTokens, stop, raw
		model:str - Model id (from models) or publisher/id for a publisher other than the constructor's
		text:str - The prompt
		system:str - System instruction - default: None
		temperature:float - default: None (model default)
		maxTokens:int - Maximum number of tokens of the answer - default: None (model default)
		arguments:dict - Extra fields of the generateContent request body (generationConfig is merged) - default: None
		Time O(1) plus the provider latency, Space O(response)
		'''

		if not isinstance(model, str) or model == '':

			raise ValueError('model must be a valid model id')

		if not isinstance(text, str) or text == '':

			raise ValueError('text must be a non empty string')

		if system is not None and (not isinstance(system, str) or system == ''):

			raise ValueError('system, if informed, must be a non empty string')

		if temperature is not None and (isinstance(temperature, bool) or not isinstance(temperature, (int, float))):

			raise ValueError('temperature, if informed, must be a number')

		if maxTokens is not None and (isinstance(maxTokens, bool) or not isinstance(maxTokens, int) or maxTokens <= 0):

			raise ValueError('maxTokens, if informed, must be a positive integer')

		if arguments is not None and not isinstance(arguments, dict):

			raise ValueError('arguments, if informed, must be a dict')

		publisher = self.publisher

		identifier = model

		if '/' in model:

			publisher, identifier = model.split('/', 1)

		body = {}

		if arguments:

			body.update(arguments)

		body['contents'] = [
			{
				'role': 'user',
				'parts': [
					{
						'text': text
					}
				]
			}
		]

		if system is not None:

			body['systemInstruction'] = {
				'parts': [
					{
						'text': system
					}
				]
			}

		generationConfig = dict(body.get('generationConfig') or {})

		if temperature is not None:

			generationConfig['temperature'] = temperature

		if maxTokens is not None:

			generationConfig['maxOutputTokens'] = maxTokens

		if generationConfig:

			body['generationConfig'] = generationConfig

		url = '%s/v1/projects/%s/locations/%s/publishers/%s/models/%s:generateContent' % (
			self.endpoint,
			quote(self.project, safe = ''),
			quote(self.location, safe = ''),
			quote(publisher, safe = ''),
			quote(identifier, safe = '')
		)

		try:

			response = self.__fetch('POST', url, payload = json.dumps(body).encode('utf-8'))

			candidates = response.get('candidates') or [{}]

			parts = (candidates[0].get('content') or {}).get('parts') or []

			usage = response.get('usageMetadata') or {}

			return {
				'text': ''.join(part.get('text', '') for part in parts if part.get('thought') is not True),
				'model': response.get('modelVersion') or identifier,
				'inputTokens': usage.get('promptTokenCount'),
				'outputTokens': usage.get('candidatesTokenCount'),
				'stop': candidates[0].get('finishReason'),
				'raw': response
			}

		except Exception as promptError:

			raise ValueError('Internal error when prompting %s on Google Agent Platform: %s' % (model, promptError)) from promptError
