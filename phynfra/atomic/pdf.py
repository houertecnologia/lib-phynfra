# -*- coding: utf-8 -*-

import io
import os
import re

import pdfplumber
import pypdf

from datetime import datetime

from fpdf import FPDF

from urllib.parse import urlparse

from weasyprint import CSS, HTML

from phynfra.aws.s3 import S3
from phynfra.google.storage import Storage

class Pdf ():
	'''
	PDF engine - reads and writes, without any layout rule
	Reading: metadata, text, tables, words, images - document gives the raw pdfplumber object
	Writing: set, append, addText, addImage, paginate, save (chainable)
	Engines: pdfplumber (reading), weasyprint (HTML + CSS), fpdf2 + pypdf (elements over the pages)
	'''

	TOP_LEFT = 'top-left'

	TOP_CENTER = 'top-center'

	TOP_RIGHT = 'top-right'

	BOTTOM_LEFT = 'bottom-left'

	BOTTOM_CENTER = 'bottom-center'

	BOTTOM_RIGHT = 'bottom-right'

	POSITIONS = (
		TOP_LEFT,
		TOP_CENTER,
		TOP_RIGHT,
		BOTTOM_LEFT,
		BOTTOM_CENTER,
		BOTTOM_RIGHT
	)

	def __init__ (self, source = None, credentials = None):
		'''
		source:bytes|io.BytesIO|str - PDF content, local path (file:// accepted), S3 URI (s3:// or s3a://) or Google Cloud Storage URI (gs://) - default: None (new empty document)
		credentials:dict - s3://: region, accessKey, secretKey | gs://: accessToken | protected PDF: password - default: None
		Time O(file), Space O(file)
		'''

		if credentials is None:

			credentials = {}

		if not isinstance(credentials, dict):

			raise ValueError('credentials must be a dict!')

		self._credentials = credentials

		self._content = None

		self._parts = []

		self._elements = []

		self._pagination = None

		self._rendered = None

		self._document = None

		if source is None:

			return

		self._content = self.__load(source)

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

	def __load (self, source):
		'''
		Content of a source - bytes, io.BytesIO, local path, file://, s3://, s3a:// or gs://
		Time O(file), Space O(file)
		'''

		if isinstance(source, io.BytesIO):

			return source.getvalue()

		if isinstance(source, (bytes, bytearray)):

			return bytes(source)

		if (not isinstance(source, str)) or (not source.strip()):

			raise ValueError('Unsupported source type: %s' % type(source))

		if source.startswith(('s3://', 's3a://')):

			parsed = urlparse(source)

			content = self.__s3(source).read(bucket = parsed.netloc, keyPrefix = parsed.path.lstrip('/'), decoder = None)

			if not content:

				raise ValueError('Failed to download content from S3: %s' % source)

			return content

		if source.startswith('gs://'):

			parsed = urlparse(source)

			content = self.__storage(source).read(bucket = parsed.netloc, keyPrefix = parsed.path.lstrip('/'), decoder = None)

			if not content:

				raise ValueError('Failed to download content from Google Cloud Storage: %s' % source)

			return content

		if source.startswith('file://'):

			source = urlparse(source).path

		with open(os.path.abspath(os.path.expanduser(source)), 'rb') as fileHandler:

			return fileHandler.read()

	def __color (self, color):
		'''
		Hexadecimal color (RRGGBB) as a tuple (red, green, blue)
		Time O(1), Space O(1)
		'''

		if (not isinstance(color, str)) or (not re.fullmatch(r'#?[0-9a-fA-F]{6}', color)):

			raise ValueError('color must be a hexadecimal RGB string like "FF0000"!')

		color = color.lstrip('#')

		return (
			int(color[0:2], 16),
			int(color[2:4], 16),
			int(color[4:6], 16)
		)

	def __invalidate (self):
		'''
		Discards the rendered content - every change on the document calls it
		Time O(1), Space O(1)
		'''

		if self._document is not None:

			self._document.close()

		self._document = None

		self._rendered = None

	def __html (self):
		'''
		Renders every HTML part with weasyprint and joins them in one PDF - each part starts on a new page
		Time O(sum of the parts), Space O(pdf)
		'''

		documents = []

		pages = []

		for part in self._parts:

			stylesheets = []

			if part['css'] is not None:

				stylesheets.append(CSS(string = part['css'], base_url = part['base']))

			document = HTML(string = part['html'], base_url = part['base']).render(stylesheets = stylesheets)

			documents.append(document)

			pages.extend(document.pages)

		return documents[0].copy(pages).write_pdf()

	def __overlay (self, writer):
		'''
		Draws the elements and the pagination with fpdf2 and merges them over the pages
		Time O(pages + elements), Space O(pdf)
		'''

		total = len(writer.pages)

		byPage = {}

		for element in self._elements:

			if element['page'] > total:

				raise ValueError('Page %d does not exist - the document has %d page(s)!' % (element['page'], total))

			byPage.setdefault(element['page'], []).append(element)

		if self._pagination is not None:

			for number in range(1, total + 1):

				byPage.setdefault(number, []).append(self._pagination)

		if len(byPage) == 0:

			return

		point = 25.4 / 72

		overlay = FPDF(unit = 'mm')

		overlay.set_auto_page_break(False)

		overlay.set_margin(0)

		overlay.c_margin = 0

		numbers = sorted(byPage.keys())

		for number in numbers:

			page = writer.pages[number - 1]

			width = float(page.mediabox.width) * point

			height = float(page.mediabox.height) * point

			overlay.add_page(format = (width, height))

			for element in byPage[number]:

				if element['type'] == 'image':

					overlay.image(
						io.BytesIO(element['content']),
						x = element['x'],
						y = element['y'],
						w = element['width'] or 0,
						h = element['height'] or 0
					)

					continue

				text = element['text']

				x = element.get('x')

				y = element.get('y')

				overlay.set_font('helvetica', size = element['size'])

				overlay.set_text_color(*element['color'])

				lineHeight = element['size'] * point

				if element['type'] == 'pagination':

					text = text.replace('{page}', str(number)).replace('{pages}', str(total))

					textWidth = overlay.get_string_width(text)

					vertical, horizontal = element['position'].split('-')

					y = element['margin'] if vertical == 'top' else height - element['margin'] - lineHeight

					x = element['margin']

					if horizontal == 'center':

						x = (width - textWidth) / 2

					if horizontal == 'right':

						x = width - element['margin'] - textWidth

				overlay.set_xy(x, y)

				overlay.cell(w = overlay.get_string_width(text), h = lineHeight, text = text)

		stamps = pypdf.PdfReader(io.BytesIO(bytes(overlay.output())))

		for index, number in enumerate(numbers):

			writer.pages[number - 1].merge_page(stamps.pages[index])

	def __render (self):
		'''
		Final PDF content: source + HTML parts + elements + pagination - kept until the next change
		Time O(pages + parts + elements), Space O(pdf)
		'''

		if self._rendered is not None:

			return self._rendered

		pieces = []

		if self._content is not None:

			pieces.append(self._content)

		if len(self._parts) > 0:

			pieces.append(self.__html())

		if len(pieces) == 0:

			raise ValueError('Cannot render an empty Pdf - use set or append first!')

		if len(pieces) == 1 and len(self._elements) == 0 and self._pagination is None:

			self._rendered = pieces[0]

			return self._rendered

		try:

			writer = pypdf.PdfWriter()

			for index, piece in enumerate(pieces):

				reader = pypdf.PdfReader(io.BytesIO(piece))

				if reader.is_encrypted:

					reader.decrypt(self._credentials.get('password') or '')

				writer.append(reader)

				if index == 0 and reader.metadata:

					writer.add_metadata(reader.metadata)

			self.__overlay(writer)

			buffer = io.BytesIO()

			writer.write(buffer)

		except ValueError:

			raise

		except Exception as renderError:

			raise ValueError('Internal error rendering the Pdf') from renderError

		self._rendered = buffer.getvalue()

		return self._rendered

	def __pages (self, page):
		'''
		List of (number, pdfplumber page) - every page when page is None
		Time O(1) for one page and O(pages) for all, Space O(pages)
		'''

		document = self.document()

		total = len(document.pages)

		if page is None:

			return [(number + 1, document.pages[number]) for number in range(total)]

		if (not isinstance(page, int)) or isinstance(page, bool) or page < 1 or page > total:

			raise ValueError('page must be an integer between 1 and %d!' % total)

		return [(page, document.pages[page - 1])]

	def document (self):
		'''
		Raw pdfplumber object of the current content
		Time O(file), Space O(file)
		'''

		if self._document is None:

			try:

				self._document = pdfplumber.open(io.BytesIO(self.__render()), password = self._credentials.get('password'))

			except ValueError:

				raise

			except Exception as openError:

				raise ValueError('Internal error opening the Pdf - invalid content or wrong password') from openError

		return self._document

	def metadata (self):
		'''
		Metadata of the document - created and modified as datetime (None when absent or unreadable)
		Time O(1), Space O(1)
		'''

		document = self.document()

		information = document.metadata or {}

		dates = {}

		for name in ('CreationDate', 'ModDate'):

			dates[name] = None

			found = re.search(r'(\d{14})', str(information.get(name) or ''))

			if found:

				try:

					dates[name] = datetime.strptime(found.group(1), '%Y%m%d%H%M%S')

				except ValueError:

					dates[name] = None

		return {
			'pages': len(document.pages),
			'title': information.get('Title'),
			'author': information.get('Author'),
			'subject': information.get('Subject'),
			'keywords': information.get('Keywords'),
			'creator': information.get('Creator'),
			'producer': information.get('Producer'),
			'created': dates['CreationDate'],
			'modified': dates['ModDate'],
			'encrypted': getattr(document.doc, 'encryption', None) is not None
		}

	def text (self, page = None):
		'''
		Text of one page or of the whole document (pages joined by a line break)
		page:int - Page number, starting at 1 - default: None (all)
		Time O(characters), Space O(characters)
		'''

		output = []

		for number, current in self.__pages(page):

			output.append(current.extract_text() or '')

		return '\n'.join(output)

	def tables (self, page = None):
		'''
		Tables of one page or of the whole document - list of {'page', 'rows'}, rows as a list of lists
		page:int - Page number, starting at 1 - default: None (all)
		Time O(objects of the pages), Space O(cells)
		'''

		output = []

		for number, current in self.__pages(page):

			for rows in current.extract_tables():

				output.append({
					'page': number,
					'rows': rows
				})

		return output

	def words (self, page = None):
		'''
		Words with coordinates (points, origin at the top left of the page) - list of {'page', 'text', 'x0', 'x1', 'top', 'bottom'}
		page:int - Page number, starting at 1 - default: None (all)
		Time O(characters), Space O(words)
		'''

		output = []

		for number, current in self.__pages(page):

			for word in current.extract_words():

				output.append({
					'page': number,
					'text': word['text'],
					'x0': word['x0'],
					'x1': word['x1'],
					'top': word['top'],
					'bottom': word['bottom']
				})

		return output

	def images (self, page = None):
		'''
		Images with coordinates (points, origin at the top left of the page) - list of {'page', 'x0', 'x1', 'top', 'bottom', 'width', 'height'}
		page:int - Page number, starting at 1 - default: None (all)
		Time O(objects of the pages), Space O(images)
		'''

		output = []

		for number, current in self.__pages(page):

			for image in current.images:

				output.append({
					'page': number,
					'x0': image['x0'],
					'x1': image['x1'],
					'top': image['top'],
					'bottom': image['bottom'],
					'width': image['width'],
					'height': image['height']
				})

		return output

	def set (self, html, css = None, base = None):
		'''
		Replaces the whole content by one HTML part
		html:str - HTML content
		css:str - CSS content - default: None
		base:str - Base path or URL for the relative links (images, fonts) - default: None (current directory)
		Time O(1) - rendered on save, Space O(html)
		'''

		self._content = None

		self._parts = []

		return self.append(html, css = css, base = base)

	def append (self, html, css = None, base = None):
		'''
		Adds one HTML part at the end of the document - it starts on a new page
		html:str - HTML content
		css:str - CSS content, applied to this part only - default: None
		base:str - Base path or URL for the relative links (images, fonts) - default: None (current directory)
		Time O(1) - rendered on save, Space O(html)
		'''

		if (not isinstance(html, str)) or (not html.strip()):

			raise ValueError('html must be a non empty string!')

		if css is not None and not isinstance(css, str):

			raise ValueError('css must be a string!')

		if base is not None and ((not isinstance(base, str)) or (not base.strip())):

			raise ValueError('base must be a path or an URL!')

		if base is None:

			base = os.getcwd() + os.sep

		self._parts.append({
			'html': html,
			'css': css,
			'base': base
		})

		self.__invalidate()

		return self

	def addText (self, page, x, y, text, size = 10, color = '000000'):
		'''
		Writes a text over a page
		page:int - Page number, starting at 1
		x:float - Distance from the left of the page, in millimeters
		y:float - Distance from the top of the page, in millimeters
		text:str - Text (latin-1 characters)
		size:float - Font size, in points - default: 10
		color:str - Hexadecimal RGB color - default: '000000'
		Time O(1) - drawn on save, Space O(text)
		'''

		if (not isinstance(page, int)) or isinstance(page, bool) or page < 1:

			raise ValueError('page must be an integer starting at 1!')

		if isinstance(x, bool) or isinstance(y, bool) or (not isinstance(x, (int, float))) or (not isinstance(y, (int, float))):

			raise ValueError('x and y must be numbers, in millimeters!')

		if (not isinstance(text, str)) or text == '':

			raise ValueError('text must be a non empty string!')

		try:

			text.encode('latin-1')

		except UnicodeEncodeError as encodeError:

			raise ValueError('text must have only latin-1 characters!') from encodeError

		if isinstance(size, bool) or (not isinstance(size, (int, float))) or size <= 0:

			raise ValueError('size must be a positive number, in points!')

		self._elements.append({
			'type': 'text',
			'page': page,
			'x': x,
			'y': y,
			'text': text,
			'size': size,
			'color': self.__color(color)
		})

		self.__invalidate()

		return self

	def addImage (self, page, x, y, source, width = None, height = None):
		'''
		Places an image over a page - with only width or only height the proportion is kept
		page:int - Page number, starting at 1
		x:float - Distance from the left of the page, in millimeters
		y:float - Distance from the top of the page, in millimeters
		source:bytes|io.BytesIO|str - Image content, local path, S3 URI or Google Cloud Storage URI
		width:float - Width, in millimeters - default: None
		height:float - Height, in millimeters - default: None
		Time O(image), Space O(image)
		'''

		if (not isinstance(page, int)) or isinstance(page, bool) or page < 1:

			raise ValueError('page must be an integer starting at 1!')

		if isinstance(x, bool) or isinstance(y, bool) or (not isinstance(x, (int, float))) or (not isinstance(y, (int, float))):

			raise ValueError('x and y must be numbers, in millimeters!')

		if width is not None and (isinstance(width, bool) or (not isinstance(width, (int, float))) or width <= 0):

			raise ValueError('width must be a positive number, in millimeters!')

		if height is not None and (isinstance(height, bool) or (not isinstance(height, (int, float))) or height <= 0):

			raise ValueError('height must be a positive number, in millimeters!')

		self._elements.append({
			'type': 'image',
			'page': page,
			'x': x,
			'y': y,
			'content': self.__load(source),
			'width': width,
			'height': height
		})

		self.__invalidate()

		return self

	def paginate (self, position = BOTTOM_RIGHT, margin = 10, text = 'Página {page} de {pages}', size = 9, color = '000000'):
		'''
		Page numbering on every page, continuous over the whole document
		position:str - Pdf.TOP_LEFT, TOP_CENTER, TOP_RIGHT, BOTTOM_LEFT, BOTTOM_CENTER or BOTTOM_RIGHT - default: Pdf.BOTTOM_RIGHT
		margin:float - Distance from the edges of the page, in millimeters - default: 10
		text:str - Template with {page} and {pages} (latin-1 characters) - default: 'Página {page} de {pages}'
		size:float - Font size, in points - default: 9
		color:str - Hexadecimal RGB color - default: '000000'
		Time O(1) - drawn on save in O(pages), Space O(1)
		'''

		if position not in self.POSITIONS:

			raise ValueError('position must be one of: %s' % ', '.join(self.POSITIONS))

		if isinstance(margin, bool) or (not isinstance(margin, (int, float))) or margin < 0:

			raise ValueError('margin must be a number greater than or equal to zero, in millimeters!')

		if (not isinstance(text, str)) or text == '':

			raise ValueError('text must be a non empty string!')

		try:

			text.encode('latin-1')

		except UnicodeEncodeError as encodeError:

			raise ValueError('text must have only latin-1 characters!') from encodeError

		if isinstance(size, bool) or (not isinstance(size, (int, float))) or size <= 0:

			raise ValueError('size must be a positive number, in points!')

		self._pagination = {
			'type': 'pagination',
			'position': position,
			'margin': margin,
			'text': text,
			'size': size,
			'color': self.__color(color)
		}

		self.__invalidate()

		return self

	def save (self, target = None):
		'''
		Saves the document - returns the bytes when target is None, otherwise the target
		target:str - Local path (file:// accepted), S3 URI (s3:// or s3a://) or Google Cloud Storage URI (gs://) - default: None
		Time O(pages + parts + elements), Space O(pdf) in local memory
		'''

		content = self.__render()

		if target is None:

			return content

		if (not isinstance(target, str)) or (not target.strip()):

			raise ValueError('target must be a local path, a S3 URI or a Google Cloud Storage URI!')

		if target.startswith(('s3://', 's3a://')):

			parsed = urlparse(target)

			self.__s3(target).write(bucket = parsed.netloc, payload = content, keyPrefix = parsed.path.lstrip('/'), contentType = 'application/pdf')

		elif target.startswith('gs://'):

			parsed = urlparse(target)

			self.__storage(target).write(bucket = parsed.netloc, payload = content, keyPrefix = parsed.path.lstrip('/'), contentType = 'application/pdf')

		else:

			path = target

			if path.startswith('file://'):

				path = urlparse(path).path

			fullpath = os.path.abspath(os.path.expanduser(path))

			os.makedirs(os.path.dirname(fullpath), exist_ok = True)

			with open(fullpath, 'wb') as fileHandler:

				fileHandler.write(content)

		return target
