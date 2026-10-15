# -*- coding: utf-8 -*-

import json

from phynfra.atomic.http import Fetcher

class Moreapp ():
	'''
	MoreApp API Client for form submissions and integrations
	'''

	def __init__ (self, customer: str, apiKey: str):
		'''
		customer:str|int - Customer numerical identifier
		apiKey:str - MoreApp API Key
		'''

		if (customer is None) or (isinstance(customer, str) and not customer.strip()):

			raise ValueError('customer must be a valid numerical identifier or non-empty string')

		if (not apiKey) or (not isinstance(apiKey, str)) or (not apiKey.strip()):

			raise ValueError('apiKey must be a non-empty string')

		self.customer = str(customer).strip()

		self.apiKey = apiKey.strip()

	def submissions (self, form: str, limit: int = None, sort: dict = None, filter: dict = None) -> list:
		'''
		Fetches submissions for a given form with pagination support
		form:str - Form unique identifier
		limit:int - Optional maximum number of submissions to return
		sort:dict|list - Optional sort criteria dict or list of dicts
		filter:dict|list - Optional filter query criteria dict or list of dicts
		'''

		if (not form) or (not isinstance(form, str)) or (not form.strip()):

			raise ValueError('form must be a non-empty string')

		if (limit is not None):

			if (not isinstance(limit, int)) or (limit < 0):

				raise ValueError('limit must be a non-negative integer or None')

			if (limit == 0):

				return []

		if (sort is not None) and (not isinstance(sort, (dict, list))):

			raise ValueError('sort must be a dict or list')

		if (filter is not None) and (not isinstance(filter, (dict, list))):

			raise ValueError('filter must be a dict or list')

		headers = {
			'Content-Type': 'application/json',
			'X-Api-Key': self.apiKey
		}

		results = []

		page = 0

		pageSize = 500

		if (limit is not None) and (limit < 500):

			pageSize = limit

		while True:

			url = 'https://api.moreapp.com/api/v1.0/customers/%s/forms/%s/submissions/filter/%s' % (self.customer, form.strip(), page)

			payloadData = {
				'pageSize': pageSize
			}

			if (sort is not None):

				payloadData['sort'] = [sort] if isinstance(sort, dict) else sort

			if (filter is not None):

				payloadData['query'] = [filter] if isinstance(filter, dict) else filter

			fetcher = Fetcher(url, False)

			try:

				response = fetcher.fetch(verb = 'POST', payload = json.dumps(payloadData), headers = headers, timeout = 60)

			except Exception as fetchError:

				raise RuntimeError('Error fetching submissions from MoreApp on page %s' % page) from fetchError

			if (not response) or (not response.get('ok')):

				statusCode = response.get('status') if response else 'Unknown'

				responseBody = response.get('response') if response else 'No response body'

				raise RuntimeError('Failed to fetch submissions from MoreApp (status %s): %s' % (statusCode, responseBody))

			try:

				responseData = json.loads(response.get('response', '{}'))

			except Exception as parseError:

				raise ValueError('Error parsing JSON response from MoreApp on page %s' % page) from parseError

			elements = responseData.get('elements', [])

			if (not elements) or (not isinstance(elements, list)) or (len(elements) == 0):

				break

			results.extend(elements)

			if (limit is not None) and (len(results) >= limit):

				return results[:limit]

			if (len(elements) < pageSize):

				break

			totalSize = responseData.get('totalSize')

			if (totalSize is not None) and (len(results) >= totalSize):

				break

			page += 1

		return results if (limit is None) else results[:limit]
