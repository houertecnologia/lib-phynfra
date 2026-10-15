# -*- coding: utf-8 -*-

import json

def recursiveObjectFlatten (source = None, parent: str = '', separator: str = '.') -> dict:
	'''
	Recursively flattens a nested dictionary or primitive into a flat key-value dictionary
	source:dict|primitive - Object or value to flatten
	parent:str - Accumulated parent prefix key
	separator:str - String separator for concatenating keys
	'''

	output = {}

	if isinstance(source, (str, int, float, bool)) or source is None:

		output[parent] = source

	elif isinstance(source, dict):

		for (key, value) in source.items():

			composedKey = '%s%s%s' % (parent, separator, key) if parent else str(key)

			if isinstance(value, dict):

				output.update(recursiveObjectFlatten(value, composedKey, separator = separator))

			elif isinstance(value, list):

				for (i, item) in enumerate(value):

					output.update(recursiveObjectFlatten(item, '%s%s%s' % (composedKey, separator, i), separator = separator))

			else:

				output[composedKey] = value

	return output

# Backward-compatibility alias
recursive_object_flatten = recursiveObjectFlatten

def flatten (source = None, parent: str = '', separator: str = '.'):
	'''
	Flattens a JSON string, dict, or list of dicts into a flat dictionary or list of flat dictionaries
	source:str|dict|list - JSON string, dict, or list of dicts to flatten
	parent:str - Optional root parent key prefix
	separator:str - String separator for concatenating keys
	'''

	if source is None:

		raise ValueError('source must not be None')

	data = None

	if isinstance(source, str):

		try:

			data = json.loads(source)

		except Exception as parseError:

			raise ValueError('JSON string source was not parseable') from parseError

	elif isinstance(source, (dict, list)):

		data = source

	else:

		raise ValueError('source must be a JSON string, dict, or list')

	if isinstance(data, dict):

		return recursiveObjectFlatten(data, parent = parent, separator = separator)

	elif isinstance(data, list):

		return [recursiveObjectFlatten(r, parent = parent, separator = separator) for r in data]

def flattenTable (source = None, separator: str = '_') -> list:
	'''
	Flattens a JSON string, dict, or list of dicts into an aligned tabular 2D structure [headers, *rows]
	source:str|dict|list - JSON string, dict, or list of dicts
	separator:str - String separator for concatenated column names (default '_')
	'''

	if source is None:

		raise ValueError('source must not be None')

	flatData = flatten(source = source, separator = separator)

	records = [flatData] if isinstance(flatData, dict) else flatData

	if (not isinstance(records, list)) or (len(records) == 0):

		return []

	headers = []

	headerSet = set()

	for record in records:

		if isinstance(record, dict):

			for key in record.keys():

				if key not in headerSet:

					headerSet.add(key)

					headers.append(key)

	rows = []

	for record in records:

		if isinstance(record, dict):

			row = [record.get(col, None) for col in headers]

			rows.append(row)

	return [headers] + rows
