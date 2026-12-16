# -*- coding: utf-8 -*-

import io
import re
import unicodedata
import pandas
import openpyxl
import os

from openpyxl.drawing.image import Image
from openpyxl.styles import PatternFill

from pandas import DataFrame as PandasDataFrame
from pyspark.sql import DataFrame as SparkDataFrame

from urllib.parse import urlparse

from phynfra.atomic.utils import sanitize
from phynfra.aws.s3 import S3
from phynfra.google.storage import Storage
from phynfra.apache.spark import DataFramer, Spark

class Picture (Image):
	'''
	openpyxl Image that keeps its content, so the workbook can be saved more than once
	(openpyxl closes the image file on the first save)
	'''

	def _data (self):
		'''
		Image content - read once and kept
		Time O(size) on first call and O(1) afterwards, Space O(size)
		'''

		if getattr(self, '_content', None) is None:

			self._content = super()._data()

		return self._content

class Excel ():
	'''
	Excel manipulation and intelligent header detection class
	Reading: detective. Writing: write, fill, image, save (chainable) - workbook gives the raw openpyxl object
	'''

	def __init__ (self, source = None, spark = None, s3 = None, storage = None):
		'''
		source:bytes|io.BytesIO|str - Excel file content, local path, S3 URI (s3:// or s3a://) or Google Cloud Storage URI (gs://) - default: None (new empty workbook)
		spark:Spark - Spark manager instance
		s3:S3 - S3 client instance
		storage:Storage - Google Cloud Storage client instance
		'''

		self._spark = spark

		self._s3 = s3

		self._storage = storage

		self._workbook = None

		self._buffer = None

		self._excelFile = None

		if source is None:

			self._workbook = openpyxl.Workbook()

			self._workbook.remove(self._workbook.active)

			return

		if isinstance(source, io.BytesIO):

			self._buffer = io.BytesIO(source.getvalue())

		elif isinstance(source, (bytes, bytearray)):

			self._buffer = io.BytesIO(source)

		elif isinstance(source, str):

			if source.startswith(('s3://', 's3a://')):

				if (not s3) or (not isinstance(s3, S3)):

					raise ValueError('An instance of S3 is required to download from S3 URI: %s' % source)

				parsed = urlparse(source)

				bucket = parsed.netloc

				key = parsed.path.lstrip('/')

				content = s3.read(bucket = bucket, keyPrefix = key, decoder = None)

				if not content:

					raise ValueError('Failed to download content from S3: %s' % source)

				self._buffer = io.BytesIO(content)

			elif source.startswith('gs://'):

				if (not storage) or (not isinstance(storage, Storage)):

					raise ValueError('An instance of Storage is required to download from Google Cloud Storage URI: %s' % source)

				parsed = urlparse(source)

				bucket = parsed.netloc

				key = parsed.path.lstrip('/')

				content = storage.read(bucket = bucket, keyPrefix = key, decoder = None)

				if not content:

					raise ValueError('Failed to download content from Google Cloud Storage: %s' % source)

				self._buffer = io.BytesIO(content)

			else:

				with open(source, 'rb') as fileHandler:

					self._buffer = io.BytesIO(fileHandler.read())

		else:

			raise ValueError('Unsupported source type: %s' % type(source))

		self._buffer.seek(0)

		self._excelFile = pandas.ExcelFile(self._buffer, engine = 'openpyxl')

	def detective (self, expectedColumns, minRatio: float = 0.6, spark = None) -> DataFramer:
		'''
		Scans sheets up to 20 rows to detect the header matching expectedColumns and loads as DataFramer
		expectedColumns:list - Expected column names to identify header
		minRatio:float - Minimum proportion of matched columns (default 0.6)
		spark:Spark - Optional Spark manager instance override
		'''

		if self._excelFile is None:

			raise ValueError('detective requires an Excel source - this instance is a new empty workbook')

		if (not expectedColumns) or (not isinstance(expectedColumns, (list, tuple, set))):

			raise ValueError('expectedColumns must be a non-empty list of column names!')

		normalizedExpected = set([sanitize(str(col)) for col in expectedColumns if col and str(col).strip()])

		if len(normalizedExpected) == 0:

			raise ValueError('expectedColumns must contain at least one valid column!')

		totalExpected = len(normalizedExpected)

		bestSheet = None

		bestHeaderRow = None

		bestRatio = 0.0

		for sheetName in self._excelFile.sheet_names:

			self._buffer.seek(0)

			sampleDf = pandas.read_excel(self._buffer, sheet_name = sheetName, header = None, nrows = 20)

			for rowIndex in range(len(sampleDf)):

				rowValues = sampleDf.iloc[rowIndex].dropna().tolist()

				sanitizedRow = set([sanitize(str(val)) for val in rowValues if val is not None and str(val).strip()])

				matched = normalizedExpected.intersection(sanitizedRow)

				ratio = len(matched) / totalExpected

				if (ratio >= minRatio) and (ratio > bestRatio):

					bestRatio = ratio

					bestSheet = sheetName

					bestHeaderRow = rowIndex

					if ratio == 1.0:

						break

			if bestRatio == 1.0:

				break

		if bestSheet is None:

			raise ValueError('No sheet matching at least %s of expected columns was found!' % minRatio)

		self._buffer.seek(0)

		fullDf = pandas.read_excel(self._buffer, sheet_name = bestSheet, header = bestHeaderRow)

		activeSpark = spark if spark else self._spark

		if not activeSpark:

			raise ValueError('A Spark instance is required to convert the Excel sheet into a DataFramer!')

		dataFramer = DataFramer(activeSpark)

		dataFramer.convertFrom(fullDf)

		return dataFramer

	def workbook (self):
		'''
		Raw openpyxl Workbook (loaded from source on first use) - for anything the shortcuts do not cover
		Time O(cells) on first use, Space O(cells)
		'''

		if self._workbook is None:

			self._buffer.seek(0)

			self._workbook = openpyxl.load_workbook(self._buffer)

		return self._workbook

	def __sheet (self, sheet, create = False):
		'''
		Worksheet by name - creates it when create is True and it does not exist
		Time O(1), Space O(1)
		'''

		if (not sheet) or (not isinstance(sheet, str)):

			raise ValueError('sheet must be a non-empty string!')

		workbook = self.workbook()

		if sheet in workbook.sheetnames:

			return workbook[sheet]

		if create == True:

			return workbook.create_sheet(sheet)

		raise ValueError('Sheet %s does not exist. Sheets: %s' % (sheet, workbook.sheetnames))

	def write (self, dataframe, sheet: str, row: int = 1, column: int = 1, header: bool = True) -> 'Excel':
		'''
		Writes a DataFrame into a sheet (created when it does not exist), starting at row and column
		dataframe:DataFramer|SparkDataFrame|PandasDataFrame - Data to write (Spark data is collected to the driver)
		sheet:str - Sheet name
		row:int - First row (default 1)
		column:int - First column (default 1)
		header:bool - Writes the column names in the first row (default True)
		Time O(rows * columns), Space O(rows * columns) in local memory
		'''

		if isinstance(dataframe, DataFramer):

			dataframe = dataframe.get()

		if isinstance(dataframe, SparkDataFrame):

			dataframe = dataframe.toPandas()

		if not isinstance(dataframe, PandasDataFrame):

			raise ValueError('dataframe must be a DataFramer, a Spark DataFrame or a pandas DataFrame!')

		if (not isinstance(row, int)) or (not isinstance(column, int)) or (row < 1) or (column < 1):

			raise ValueError('row and column must be integers starting at 1!')

		worksheet = self.__sheet(sheet, True)

		currentRow = row

		if header == True:

			for (index, name) in enumerate(dataframe.columns):

				worksheet.cell(row = currentRow, column = column + index, value = str(name))

			currentRow += 1

		for record in dataframe.itertuples(index = False, name = None):

			for (index, value) in enumerate(record):

				if isinstance(value, (list, tuple, dict, set)):

					value = str(value)

				elif pandas.isna(value):

					value = None

				worksheet.cell(row = currentRow, column = column + index, value = value)

			currentRow += 1

		return self

	def fill (self, sheet: str, cells: str, color: str) -> 'Excel':
		'''
		Paints the background of a cell or a range (PatternFill solid)
		sheet:str - Sheet name
		cells:str - Cell or range (e.g. 'A1', 'A1:D1')
		color:str - RGB hexadecimal color (e.g. 'FFFF00' or '#FFFF00')
		Time O(cells), Space O(1)
		'''

		if (not cells) or (not isinstance(cells, str)):

			raise ValueError('cells must be a cell or a range (e.g. A1 or A1:D1)!')

		if (not color) or (not isinstance(color, str)):

			raise ValueError('color must be a RGB hexadecimal string (e.g. FFFF00)!')

		worksheet = self.__sheet(sheet)

		color = color.strip().lstrip('#').upper()

		pattern = PatternFill(start_color = color, end_color = color, fill_type = 'solid')

		selection = worksheet[cells.strip()]

		if not isinstance(selection, tuple):

			selection = ((selection,),)

		for line in selection:

			if not isinstance(line, tuple):

				line = (line,)

			for cell in line:

				cell.fill = pattern

		return self

	def image (self, sheet: str, cell: str, source) -> 'Excel':
		'''
		Inserts an image anchored in a cell
		sheet:str - Sheet name
		cell:str - Anchor cell (e.g. 'B2')
		source:bytes|io.BytesIO|str - Image content or local path
		Time O(size), Space O(size)
		'''

		if (not cell) or (not isinstance(cell, str)):

			raise ValueError('cell must be a cell reference (e.g. B2)!')

		worksheet = self.__sheet(sheet)

		if isinstance(source, (bytes, bytearray)):

			source = io.BytesIO(source)

		elif isinstance(source, str):

			with open(source, 'rb') as fileHandler:

				source = io.BytesIO(fileHandler.read())

		elif not isinstance(source, io.BytesIO):

			raise ValueError('Unsupported image source type: %s' % type(source))

		worksheet.add_image(Picture(source), cell.strip())

		return self

	def save (self, target: str = None):
		'''
		Saves the workbook - returns the bytes when target is None, otherwise the target
		target:str - Local path, S3 URI (s3:// or s3a://) or Google Cloud Storage URI (gs://) - default: None
		Time O(cells), Space O(file) in local memory
		'''

		workbook = self.workbook()

		if len(workbook.sheetnames) == 0:

			raise ValueError('Cannot save an Excel without sheets!')

		buffer = io.BytesIO()

		workbook.save(buffer)

		content = buffer.getvalue()

		if target is None:

			return content

		if (not isinstance(target, str)) or (not target.strip()):

			raise ValueError('target must be a local path, a S3 URI or a Google Cloud Storage URI!')

		contentType = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'

		if target.startswith(('s3://', 's3a://')):

			if (not self._s3) or (not isinstance(self._s3, S3)):

				raise ValueError('An instance of S3 is required to save to S3 URI: %s' % target)

			parsed = urlparse(target)

			self._s3.write(bucket = parsed.netloc, payload = content, keyPrefix = parsed.path.lstrip('/'), contentType = contentType)

		elif target.startswith('gs://'):

			if (not self._storage) or (not isinstance(self._storage, Storage)):

				raise ValueError('An instance of Storage is required to save to Google Cloud Storage URI: %s' % target)

			parsed = urlparse(target)

			self._storage.write(bucket = parsed.netloc, payload = content, keyPrefix = parsed.path.lstrip('/'), contentType = contentType)

		else:

			fullpath = os.path.abspath(os.path.expanduser(target))

			os.makedirs(os.path.dirname(fullpath), exist_ok = True)

			with open(fullpath, 'wb') as fileHandler:

				fileHandler.write(content)

		return target
