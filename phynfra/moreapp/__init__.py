# -*- coding: utf-8 -*-

import json
import re
import sys
import random
import string

from bson.objectid import ObjectId

from phynfra.atomic.http import Fetcher

ROOT = 'root'

def toSQL (_data):
	'''
	'''

	output = {
		'sql': [],
		'structure': _data.copy()
	}

	for (table, configuration) in _data.items():

		# Fetch first father with fields

		if table != ROOT:

			# ---

			while len(_data[configuration['parent']]['fields']) == 0:

				configuration['parent'] = _data[configuration['parent']]['parent']

			# ---

			if len(configuration['fields']) > 0:

				# ---

				pathReference = _data[table]['parent']

				while pathReference != None:

					output['structure'][table]['path'].append(pathReference)

					pathReference =  _data[pathReference]['parent']

				# ---

				output['structure'][table]['parent'] = configuration['parent']

				configuration['fields'].insert(0, {
					'widget': 'br.com.houer:fk',
					'comment': 'Foreign key to %s' % (configuration['parent']),
					'column': 'id_%s' % (configuration['parent']),
					'notnull': False,
					'default': None,
					'propertytoaccess': None
				})

				# TODO ADD FOREIGKN KEY TO END

				configuration['fields'].insert(0, {
					'widget': 'br.com.houer:pk',
					'comment': 'Primary key to %s' % (table),
					'column': 'id',
					'notnull': True,
					'default': None,
					'propertytoaccess': None
				})

				# TODO ADD PRIARY KEY TO END
				# TODO ADD CREATEDAT...

		else:

			configuration['fields'].insert(0, {
				'widget': 'br.com.houer:pk',
				'comment': 'Primary key to %s' % (table),
				'column': 'id',
				'notnull': True,
				'default': None,
				'propertytoaccess': None
			})

			# TODO ADD CREATEDAT, && METADATA info, meta, id, etc

		# ---

		# IMPROVE MOREAPP MAP WIDGET

		if len(configuration['fields']) > 0:

			columns = ', \n'.join(['\t%s %s %s' % (
				f['column'],
				'char(24)' if f['widget'] in ['br.com.houer:pk', 'br.com.houer:fk'] else 'text',
				'not null' if f['notnull'] == True else 'null',
			) for f in configuration['fields']])

			comments = '; '.join([c['comment'].strip() for c in configuration['fields']])

			output['sql'].append('DROP TABLE IF EXISTS %s;' % table)

			sql = "CREATE TABLE %s (\n%s\n);\nCOMMENT ON TABLE %s IS 'AFTER %s :: %s';" % (table, columns, table, 'ROOT' if configuration['parent'] == None else configuration['parent'], comments)

			output['sql'].append(sql)

	return output

def recursiveExtractTable (eID, output, fields, table, parent):
	'''
	'''

	if not fields or len(fields) == 0:

		return

	if table not in output:

		output[table] = {
			'me': table,
			'parent': None if eID == 0 else parent,
			'path': [],
			'fields': []
		}

	for field in fields:

		if 'properties' in field:

			properties = field['properties']

			if 'form' in properties:

				if ('fields' in properties['form']) and (len(properties['form']['fields']) > 0):

					recursiveExtractTable((eID + 1), output, properties['form']['fields'], properties['data_name'], table)

			else:

				if 'data_name' in properties:

					# ---

					propertyToAccess = None

					if (field['widget'] == 'com.moreapps:search:1') and ('filter_fields' in properties) and (len(properties['filter_fields']) > 0):

						propertyToAccess = properties['filter_fields'][0].split('.')[1]

					# ---

					output[table]['fields'].append({
						'widget': field['widget'],
						'comment': properties['label_text'],
						'column': properties['data_name'],
						'notnull': False, #('required' in properties) and (properties['required'] == True),
						'default': properties['text_default_value'] if 'text_default_value' in properties else None,
						'propertytoaccess': propertyToAccess
					})

def recursiveExtractFields (record, table, parentID, structure, output):
	'''
	'''

	global ROOT

	_id = str(ObjectId())

	values = []

	keys = list(record.keys())

	keys = keys + [f['column'] for f in structure[table]['fields'] if f['widget'] in ['br.com.houer:pk', 'br.com.houer:fk']]

	updatedKeys = keys.copy()

	# ---

	for k in keys:

		if k not in record:

			#print('\t', k, ' => ', parentID, _id)

			field = [f for f in structure[table]['fields'] if f['column'] == k][0]

			if field['widget'] == 'br.com.houer:pk':

				if table == ROOT:

					values.append("'%s'" % parentID)

				else:

					values.append("'%s'" % _id)

			elif field['widget'] == 'br.com.houer:fk':

				values.append("'%s'" % parentID)

			else:

				print(kType, k, 'coco')

		else:

			kType = type(record[k])

			if kType is dict:

				fieldData = [f for f in structure[table]['fields'] if f['column'] == k]

				if len(fieldData) > 0:

					field = fieldData[0]

					values.append("'%s'" % record[k][field['propertytoaccess']])

				else:

					values.append("'%s'" % str(record[k]))

			elif kType is str:

				values.append("'%s'" % record[k])

			elif kType is list:

				updatedKeys.remove(k)

				for item in record[k]:

					#nextID = parentID if len(structure[k]['fields']) == 0 else _id
					#print(k, ' => ', len(structure[k]['fields']), parentID, _id, ' :: NEXT: ', nextID)

					recursiveExtractFields(item, k, parentID, structure, output)

			else:

				values.append("'%s'" % '0000000')

	sql = 'INSERT INTO %s (%s) VALUES (%s);' % (table, ', '.join(updatedKeys), ', '.join(values))

	if len(updatedKeys) > 0:

		output.append(sql)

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

	def form (self, form: str) -> dict:
		'''
		Fetches form definition and fields by form ID
		form:str - Form unique identifier
		'''

		if (not form) or (not isinstance(form, str)) or (not form.strip()):

			raise ValueError('form must be a non-empty string')

		headers = {
			'Content-Type': 'application/json',
			'X-Api-Key': self.apiKey
		}

		url = 'https://api.moreapp.com/api/v1.0/forms/customer/%s/forms/%s' % (self.customer, form.strip())

		fetcher = Fetcher(url, False)

		try:

			response = fetcher.fetch(verb = 'GET', headers = headers, timeout = 60)

		except Exception as fetchError:

			raise RuntimeError('Error fetching form %s from MoreApp' % form.strip()) from fetchError

		if (not response) or (not response.get('ok')):

			statusCode = response.get('status') if response else 'Unknown'

			responseBody = response.get('response') if response else 'No response body'

			raise RuntimeError('Failed to fetch form from MoreApp (status %s): %s' % (statusCode, responseBody))

		try:

			responseData = json.loads(response.get('response', '{}'))

		except Exception as parseError:

			raise ValueError('Error parsing JSON response for form %s from MoreApp' % form.strip()) from parseError

		return responseData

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

	def submissionsToSQL (self, form: str, root: str = 'root', limit: int = None, sort: dict = None, filter: dict = None) -> dict:
		'''
		Downloads form definition, builds DDL and table structure, fetches submissions and generates DML
		form:str - Form unique identifier
		root:str - Root table name (defaults to 'root')
		limit:int - Optional maximum submissions to process
		sort:dict|list - Optional sort criteria
		filter:dict|list - Optional filter criteria
		'''

		global ROOT

		if (not form) or (not isinstance(form, str)) or (not form.strip()):

			raise ValueError('form must be a non-empty string')

		if (not root) or (not isinstance(root, str)) or (not root.strip()):

			raise ValueError('root table name must be a non-empty string')

		ROOT = root.strip()

		formData = self.form(form)

		if (not formData) or ('fields' not in formData) or (not isinstance(formData['fields'], list)):

			raise ValueError('Form %s does not contain valid fields' % form)

		tables = {}

		recursiveExtractTable(0, tables, formData['fields'], ROOT, None)

		ddl = toSQL(tables)

		submissionsList = self.submissions(form = form, limit = limit, sort = sort, filter = filter)

		dml = []

		for element in submissionsList:

			rID = str(ObjectId())

			recursiveExtractFields(element.get('data', {}), ROOT, rID, ddl['structure'], dml)

		return {
			'ddl': ddl['sql'],
			'dml': dml,
			'structure': ddl['structure']
		}
