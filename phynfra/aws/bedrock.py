# -*- coding: utf-8 -*-

import boto3

class Bedrock ():
	'''
	AWS Bedrock - same interface of phynfra.google.agentplatform.AgentPlatform
	Lists the models, sends a prompt to the chosen model and returns the answer - raw gives the whole provider response
	All methods raise ValueError when some error happens
	'''

	def __init__ (self, region = None, accessKey = None, secretKey = None):
		'''
		region:str - AWS Region
		accessKey:str - AWS Access Key ID
		secretKey:str - AWS Secret Access Key
		Time O(1), Space O(1)
		'''

		if not isinstance(region, str) or region == '':

			raise ValueError('Region must be a valid AWS Region string')

		if not isinstance(accessKey, str) or accessKey == '':

			raise ValueError('AWS Access Key ID must be a valid AWS Access Key')

		if not isinstance(secretKey, str) or secretKey == '':

			raise ValueError('AWS Secret Access Key must be a valid AWS Secret Access Key')

		try:

			self.client = boto3.client('bedrock', region_name = region, aws_access_key_id = accessKey, aws_secret_access_key = secretKey)

			self.runtime = boto3.client('bedrock-runtime', region_name = region, aws_access_key_id = accessKey, aws_secret_access_key = secretKey)

		except Exception as botoError:

			raise ValueError('Internal error initializating Bedrock Boto Client') from botoError

	def models (self, provider = None):
		'''
		List the foundation models - each item: id, name, provider, raw
		provider:str - Provider of the models (anthropic, amazon, meta...) - default: None (all)
		Time O(n), Space O(n) - n = models listed
		'''

		if provider is not None and (not isinstance(provider, str) or provider == ''):

			raise ValueError('provider, if informed, must be a valid model provider')

		try:

			arguments = {}

			if provider is not None:

				arguments['byProvider'] = provider

			response = self.client.list_foundation_models(**arguments)

			output = []

			for item in response.get('modelSummaries', []):

				output.append({
					'id': item.get('modelId'),
					'name': item.get('modelName'),
					'provider': item.get('providerName'),
					'raw': item
				})

			return output

		except Exception as listError:

			raise ValueError('Internal error when listing the models of %s from Bedrock: %s' % (provider, listError)) from listError

	def prompt (self, model = None, text = None, system = None, temperature = None, maxTokens = None, arguments = None):
		'''
		Sends a prompt to a model and returns: text, model, inputTokens, outputTokens, stop, raw
		model:str - Model id (from models) or inference profile id
		text:str - The prompt
		system:str - System instruction - default: None
		temperature:float - default: None (model default)
		maxTokens:int - Maximum number of tokens of the answer - default: None (model default)
		arguments:dict - Extra arguments of the Converse request (inferenceConfig is merged) - default: None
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

		request = {}

		if arguments:

			request.update(arguments)

		request['modelId'] = model

		request['messages'] = [
			{
				'role': 'user',
				'content': [
					{
						'text': text
					}
				]
			}
		]

		if system is not None:

			request['system'] = [
				{
					'text': system
				}
			]

		inferenceConfig = dict(request.get('inferenceConfig') or {})

		if temperature is not None:

			inferenceConfig['temperature'] = temperature

		if maxTokens is not None:

			inferenceConfig['maxTokens'] = maxTokens

		if inferenceConfig:

			request['inferenceConfig'] = inferenceConfig

		try:

			response = self.runtime.converse(**request)

			content = ((response.get('output') or {}).get('message') or {}).get('content') or []

			usage = response.get('usage') or {}

			return {
				'text': ''.join(part.get('text', '') for part in content),
				'model': model,
				'inputTokens': usage.get('inputTokens'),
				'outputTokens': usage.get('outputTokens'),
				'stop': response.get('stopReason'),
				'raw': response
			}

		except Exception as promptError:

			raise ValueError('Internal error when prompting %s on Bedrock: %s' % (model, promptError)) from promptError
