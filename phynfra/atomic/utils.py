# -*- coding: utf-8 -*-

import re
import unicodedata

from datetime import date

def is_string (value):
	'''
	'''

	return isinstance(value, str) and value != '' and value != None

def is_not_string (value):
	'''
	'''

	return (not isinstance(value, str)) or value == '' or value == None

def is_list (value):
	'''
	'''

	return isinstance(value, list) and len(value) > 0

def is_not_list (value):
	'''
	'''

	return (not isinstance(value, list)) or len(value) == 0

def slug(value):
	'''
	'''
	
	s = unicodedata.normalize("NFKD", value)
	s = s.encode("ascii", "ignore").decode("ascii")
	s = re.sub(r"[^A-Za-z0-9\s-]", "", s)
	s = s.strip().lower()
	s = re.sub(r"[\s_]+", "-", s)
	s = re.sub(r"-{2,}", "-", s)
	
	return s.strip("-")

def sanitize (value: str) -> str:
	'''
	Converts text to ASCII, removes accents, replaces non-alphanumeric chars with underscore,
	forces lowercase, collapses multiple underscores and trims edges
	'''

	if not value:

		return ''

	s = unicodedata.normalize('NFKD', str(value))

	s = s.encode('ascii', 'ignore').decode('ascii')

	s = s.lower()

	s = re.sub(r'[^a-z0-9]+', '_', s)

	s = re.sub(r'_+', '_', s)

	return s.strip('_')

def to_number (value):
	'''
	Converts a brazilian formatted number or currency text into float - "R$ 1.234,56" -> 1234.56
	Returns None when value is None, empty, not a number or has more than one number
	Rules: comma is the decimal separator; dot is thousands separator when there is a comma, more than one dot, or exactly 3 digits after a single dot ("1.234" -> 1234.0); otherwise the dot is decimal ("1234.56" -> 1234.56)
	Negative: leading or trailing minus sign, or parentheses - "(1.234,56)" -> -1234.56
	value:str|int|float - Text or number
	Time O(n), Space O(n) - n = length of the text
	'''

	if value is None or isinstance(value, bool):

		return None

	if isinstance(value, (int, float)):

		return float(value)

	text = str(value).strip()

	if text == '':

		return None

	negative = False

	if text.startswith('(') and text.endswith(')'):

		negative = True

	if '-' in text:

		negative = True

	numbers = re.findall(r'[0-9][0-9.,]*', text)

	if len(numbers) != 1:

		return None

	text = numbers[0].rstrip('.,')

	if ',' in text:

		text = text.replace('.', '')

		pieces = text.split(',')

		text = '%s.%s' % (''.join(pieces[:-1]), pieces[-1])

	elif text.count('.') > 1:

		text = text.replace('.', '')

	elif re.fullmatch(r'[0-9]{1,3}\.[0-9]{3}', text):

		text = text.replace('.', '')

	try:

		number = float(text)

	except ValueError:

		return None

	if negative == True:

		number = -number

	return number

def find_date (text):
	'''
	Finds the first valid date in a free text and returns it as datetime.date - None when there is no date
	Formats: dd/mm/yyyy, dd-mm-yyyy, dd.mm.yyyy, the same with 2 digits year (00-69 -> 2000s, 70-99 -> 1900s) and yyyy-mm-dd
	text:str - Free text
	Time O(n), Space O(1) - n = length of the text
	'''

	if (not text) or (not isinstance(text, str)):

		return None

	pattern = r'(?<![0-9])(?:(?P<year1>[0-9]{4})-(?P<month1>[0-9]{1,2})-(?P<day1>[0-9]{1,2})|(?P<day2>[0-9]{1,2})(?P<separator>[/.-])(?P<month2>[0-9]{1,2})(?P=separator)(?P<year2>[0-9]{4}|[0-9]{2}))(?![0-9])'

	for match in re.finditer(pattern, text):

		if match.group('year1'):

			year = int(match.group('year1'))

			month = int(match.group('month1'))

			day = int(match.group('day1'))

		else:

			year = int(match.group('year2'))

			month = int(match.group('month2'))

			day = int(match.group('day2'))

			if len(match.group('year2')) == 2:

				if year <= 69:

					year += 2000

				else:

					year += 1900

		try:

			return date(year, month, day)

		except ValueError:

			continue

	return None
