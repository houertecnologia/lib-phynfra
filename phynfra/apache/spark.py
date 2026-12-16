# -*- coding: utf-8 -*-

import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import isnan
from pyspark.sql.window import Window
from pyspark.sql.utils import AnalysisException

from pandas import DataFrame as PandasDataFrame
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql.types import ArrayType, DoubleType, FloatType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

from delta.tables import DeltaTable

from urllib.parse import urlparse

from phynfra.atomic.utils import sanitize
from phynfra.java.jars import resolveJars
from phynfra.java.jdbc import isJdbc, jdbcDriver

PROFILES = {
	'vanilla': {
		'spark.master': 'local[*]'
	},
	'delta': {
		'spark.master': 'local[*]',
		'spark.sql.extensions': 'io.delta.sql.DeltaSparkSessionExtension',
		'spark.sql.catalog.spark_catalog': 'org.apache.spark.sql.delta.catalog.DeltaCatalog',
		'spark.serializer': 'org.apache.spark.serializer.KryoSerializer',
		'spark.databricks.delta.schema.autoMerge.enabled': 'true',
		'spark.sql.sources.partitionOverwriteMode': 'dynamic'
	}
}

class Spark ():
	'''
	Spark Class
	Manages SparkSession
	SparkSession is to run code inside the container to reach "datanode", to query and write data
	spark-submit is not runnable from this class. It requires spark-cli installed in local machine
	'''
	
	def __init__ (self, application: str, configuration: dict = None, level: str = 'WARN', profile: str = 'delta') -> None:
		'''
		Initialize a SparkSession with profiles and custom configurations
		application:str - Application name
		configuration:dict - Custom Spark configurations (overrides profile defaults); 'spark.jars.packages' and 'spark.jars' are added to the built-in ones (phynfra.java.jars: PACKAGES, JARS)
		level:str - Log level (e.g. 'WARN', 'INFO', 'DEBUG', 'ERROR')
		profile:str - Profile name ('vanilla' or 'delta', defaults to 'delta')
		'''

		if (not application) or (not isinstance(application, str)):

			raise ValueError('Spark Application Name must be a non-empty string!')

		if (profile is not None) and (profile not in PROFILES):

			raise ValueError('Invalid Spark profile: %s. Expected one of: %s' % (profile, list(PROFILES.keys())))

		if (configuration is not None) and (not isinstance(configuration, dict)):

			raise ValueError('Configuration must be a dictionary or None!')

		effectiveConfiguration = {}

		if (profile in PROFILES):

			effectiveConfiguration.update(PROFILES[profile])

		if isinstance(configuration, dict):

			effectiveConfiguration.update(configuration)

		effectiveConfiguration.update(resolveJars(effectiveConfiguration))

		try:

			builder = SparkSession.builder.appName(application)

			for (key, value) in effectiveConfiguration.items():

				builder.config(str(key).strip(), str(value).strip())

			self.spark = builder.getOrCreate()

		except Exception as error:

			raise error

		try:

			if level and hasattr(self.spark, 'sparkContext') and self.spark.sparkContext:

				self.spark.sparkContext.setLogLevel(str(level).strip())

		except Exception as error:

			raise error

	def get (self):
		'''
		Get spark session
		'''

		return self.spark

	def connect (self, url: str, arguments: dict = None):
		'''
		Open a raw JDBC connection (java.sql.Connection) inside the Spark JVM, using the same built-in jars
		The caller owns the connection and must close it
		url:str* - JDBC URL (e.g. jdbc:redshift://host:5439/database)
		arguments:dict - Connection properties: user, password, driver (class override), ...
		Time O(1), Space O(1)
		'''

		if (not url) or (not isJdbc(url)):

			raise ValueError('Cannot connect without a valid JDBC URL (jdbc:<database>:...)')

		properties = arguments.copy() if isinstance(arguments, dict) else {}

		driverClass = properties.pop('driver', None) or jdbcDriver(url)

		jvm = self.spark.sparkContext._jvm

		# DriverManager does not see jars loaded by spark.jars, so the driver is instantiated by Spark's class loader
		loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()

		driver = jvm.java.lang.Class.forName(driverClass, True, loader).newInstance()

		javaProperties = jvm.java.util.Properties()

		for (key, value) in properties.items():

			javaProperties.setProperty(str(key), str(value))

		connection = driver.connect(url.strip(), javaProperties)

		if connection is None:

			raise ValueError('Driver %s does not accept the URL: %s' % (driverClass, url))

		return connection

	def execute (self, url: str, sql, arguments: dict = None) -> list:
		'''
		Execute any SQL (DDL, INSERT, DELETE, TRUNCATE, UNLOAD, ...) through JDBC inside the Spark JVM
		All statements run in one transaction: commit at the end, rollback if any fails. The connection is always closed
		url:str* - JDBC URL
		sql:str|list* - One statement or a list of statements
		arguments:dict - Connection properties: user, password, driver (class override), ...
		Returns the affected rows per statement (-1 when not applicable)
		Time O(n) statements, Space O(n) locally - data never leaves the database
		'''

		statements = sql

		if isinstance(sql, str):

			statements = [sql]

		if (not statements) or (not isinstance(statements, (list, tuple))):

			raise ValueError('Cannot execute: sql must be a non-empty string or a list of non-empty strings')

		for statement in statements:

			if (not isinstance(statement, str)) or (not statement.strip()):

				raise ValueError('Cannot execute: sql must be a non-empty string or a list of non-empty strings')

		connection = self.connect(url, arguments)

		try:

			connection.setAutoCommit(False)

			affected = []

			for statement in statements:

				javaStatement = connection.createStatement()

				try:

					javaStatement.execute(statement)

					affected.append(javaStatement.getUpdateCount())

				finally:

					javaStatement.close()

			connection.commit()

			return affected

		except Exception as error:

			connection.rollback()

			raise error

		finally:

			connection.close()

	def stop (self):
		'''
		Stop Spark Session
		'''

		self.spark.stop()

	def restore (self, destination: str, version = None, timestamp = None) -> 'DataFramer':
		'''
		Restores a Delta Lake table to a previous version or timestamp
		destination:str - Target path / URI of the Delta table
		version:int|str - Version number to restore to
		timestamp:str - Timestamp to restore to
		'''

		if (not destination) or (not isinstance(destination, str)) or (not destination.strip()):

			raise ValueError('Destination must be a non-empty string!')

		if (version is None) and (timestamp is None):

			raise ValueError('At least one of version or timestamp must be provided for restore!')

		try:

			deltaTable = DeltaTable.forPath(self.spark, destination.strip())

			if version is not None:

				targetVersion = int(version) if isinstance(version, (int, str)) else version

				deltaTable.restoreToVersion(targetVersion)

			elif timestamp is not None:

				deltaTable.restoreToTimestamp(str(timestamp).strip())

			return DataFramer(self).read(destination.strip())

		except Exception as error:

			raise error

class DataFramer ():
	'''
	Encapsulates Operations of/to a SparkDataFrame
	'''

	def __init__ (self, spark):
		'''
		spark:Spark - A phynfra spark manager to retrieve session
		'''

		if isinstance(spark, Spark):

			self._spark = spark.get()

			self.dataframe = None

		else:

			raise ValueError('Cannot create a DataFrame without Spark Session (spark argument)')

	def get (self):
		'''
		Returns the current dataframe
		'''

		return self.dataframe

	def create (self, schema):
		'''
		Create an empty dataframe by a schema
		'''

		# TODO: handle schema

		self.dataframe = self._spark.createDataFrame([], schema = schema)

		return self

	def append (self, data):
		'''
		'''

		if (not data) or (len(data) == 0):

			raise ValueError('To append data to a DataFrame it should be a list of data according to DataFrame schema')

		if not self.dataframe:

			raise ValueError('DataFramer\'s DataFrame does not exists. Create it first.')

		new = self._spark.createDataFrame(data, schema = self.dataframe.schema)

		self.dataframe = self.dataframe.union(new)

		del new

		return self

	def read (self, fullpath: str, arguments: dict = None, version = None, timestamp = None) -> 'DataFramer':
		'''
		Build-in is a capacity of Spark itself with Delta Time Travel support
		fullpath:str* - URI; 'jdbc:<database>://...' reads from a database (see readJdbc)
		arguments:dict - Spark read options
		version:int|str - Version number for Delta Time Travel (versionAsOf)
		timestamp:str - Timestamp string for Delta Time Travel (timestampAsOf)
		'''

		if not fullpath:

			raise ValueError('Cannot read to a DataFrame an empty or None fullpath')

		if isJdbc(fullpath):

			return self.readJdbc(fullpath, arguments, version, timestamp)

		try:

			parsed = urlparse(fullpath.rstrip('/'))

			basename = os.path.basename(parsed.path)

			filename, extension = os.path.splitext(basename)

			readOptions = arguments.copy() if isinstance(arguments, dict) else {}

			# Map time travel options with precedence of version over timestamp
			if version is not None:

				readOptions['versionAsOf'] = version

			elif timestamp is not None:

				readOptions['timestampAsOf'] = str(timestamp).strip()

			if 'format' not in readOptions:

				fileExtension = extension[1:] if extension.startswith('.') else extension

				readOptions['format'] = fileExtension if fileExtension else 'delta'

			self.dataframe = self.loadDataFrameNative(fullpath, readOptions)

			return self

		except Exception as error:

			raise error

	def readJdbc (self, url: str, arguments: dict = None, version = None, timestamp = None) -> 'DataFramer':
		'''
		Read a table or a query from a database through Spark JDBC (driver class resolved by phynfra.java.jdbc.DRIVERS)
		url:str* - JDBC URL (e.g. jdbc:postgresql://host:5432/database)
		arguments:dict* - Spark JDBC options: dbtable or query (exactly one), user, password, partitionColumn, lowerBound, upperBound, numPartitions, fetchsize, driver, ...
		Time O(rows), Space O(partition) in the local JVM
		'''

		if (version is not None) or (timestamp is not None):

			raise ValueError('Time Travel (version, timestamp) is not supported on JDBC')

		readOptions = arguments.copy() if isinstance(arguments, dict) else {}

		if ('dbtable' in readOptions) == ('query' in readOptions):

			raise ValueError('JDBC read requires exactly one of "dbtable" or "query" in arguments')

		if 'driver' not in readOptions:

			readOptions['driver'] = jdbcDriver(url)

		readOptions['url'] = url.strip()

		readOptions['format'] = 'jdbc'

		try:

			self.dataframe = self._spark.read.load(**readOptions)

			return self

		except Exception as error:

			raise error

	def writeJdbc (self, url: str, arguments: dict = None, dataframe: SparkDataFrame = None, mode: str = 'append', partitions = None, overwrite: bool = None) -> 'DataFramer':
		'''
		Write the DataFrame to a database table through Spark JDBC (driver class resolved by phynfra.java.jdbc.DRIVERS)
		url:str* - JDBC URL (e.g. jdbc:redshift://host:5439/database)
		arguments:dict* - Spark JDBC options: dbtable (required), user, password, batchsize, truncate, numPartitions, driver, ...
		dataframe:SparkDataFrame - DataFrame to be written (defaults to self.dataframe)
		mode:str - Write mode ('append', 'overwrite', 'ignore', 'error', defaults to 'append')
		Time O(rows), Space O(partition) in the local JVM
		'''

		targetDataFrame = dataframe if isinstance(dataframe, SparkDataFrame) else self.dataframe

		if not targetDataFrame:

			raise ValueError('Cannot write: DataFramer has no active DataFrame')

		writeOptions = arguments.copy() if isinstance(arguments, dict) else {}

		if not writeOptions.get('dbtable'):

			raise ValueError('JDBC write requires "dbtable" in arguments')

		if partitions or ('partitions' in writeOptions) or ('partition_columns' in writeOptions):

			raise ValueError('Partition columns are not supported on JDBC write')

		effectiveMode = mode

		if (overwrite is True):

			effectiveMode = 'overwrite'

		writeOptions.pop('format', None)

		if 'driver' not in writeOptions:

			writeOptions['driver'] = jdbcDriver(url)

		writeOptions['url'] = url.strip()

		try:

			targetDataFrame.write.format('jdbc').options(**writeOptions).mode(effectiveMode).save()

			return self

		except Exception as error:

			raise error

	def write (self, fullpath: str, arguments: dict = None, dataframe: SparkDataFrame = None, mode: str = 'append', partitions = None, overwrite: bool = None) -> 'DataFramer':
		'''
		Unified write method supporting simple and partitioned writes with Delta Lake default
		fullpath:str* - Target URI (e.g. s3a://..., file://...); 'jdbc:<database>://...' writes to a database table (see writeJdbc)
		arguments:dict - Spark write options
		dataframe:SparkDataFrame - DataFrame to be written (defaults to self.dataframe)
		mode:str - Write mode ('append', 'overwrite', 'ignore', 'error', defaults to 'append')
		partitions:list|str - Partition column names
		overwrite:bool - Legacy flag for backwards compatibility
		'''

		if (not fullpath) or (not isinstance(fullpath, str)):

			raise ValueError('Cannot write to a destination without a valid fullpath string')

		if isJdbc(fullpath):

			return self.writeJdbc(fullpath, arguments, dataframe, mode, partitions, overwrite)

		targetDataFrame = dataframe if isinstance(dataframe, SparkDataFrame) else self.dataframe

		if not targetDataFrame:

			raise ValueError('Cannot write: DataFramer has no active DataFrame')

		try:

			# Resolve legacy overwrite flag if explicitly provided
			effectiveMode = mode

			if (overwrite is True):

				effectiveMode = 'overwrite'

			elif (overwrite is False) and (mode == 'append'):

				effectiveMode = 'append'

			# Parse path and extension, stripping trailing slashes
			cleanPath = fullpath.rstrip('/')

			parsed = urlparse(cleanPath)

			basename = os.path.basename(parsed.path)

			filename, extension = os.path.splitext(basename)

			fileExtension = extension[1:] if extension.startswith('.') else extension

			# Normalize write arguments
			writeOptions = arguments.copy() if isinstance(arguments, dict) else {}

			# Determine file format: arguments['format'] > fileExtension > 'delta'
			if ('format' in writeOptions) and writeOptions['format']:

				fileFormat = str(writeOptions.pop('format')).strip()

			elif fileExtension:

				fileFormat = fileExtension.strip()

			else:

				fileFormat = 'delta'

			# Medallion architecture compliance check
			lowerPath = fullpath.lower()

			protectedZones = ['bronze', 'silver', 'gold']

			for zone in protectedZones:

				patterns = ['/%s/' % zone, '/%s' % zone, '-%s/' % zone, '-%s' % zone]

				if any([pattern in lowerPath for pattern in patterns]):

					if fileFormat.lower() != 'delta':

						raise ValueError('Medallion architecture violation: %s zone requires Delta Lake (delta) format, but received: %s' % (zone, fileFormat))

					break

			# Resolve partition columns: partitions argument > writeOptions['partitions'] > writeOptions['partition_columns']
			rawPartitions = partitions

			if (rawPartitions is None):

				if ('partitions' in writeOptions):

					rawPartitions = writeOptions.pop('partitions')

				elif ('partition_columns' in writeOptions):

					rawPartitions = writeOptions.pop('partition_columns')

			if isinstance(rawPartitions, str):

				partitionColumns = [rawPartitions.strip()]

			elif isinstance(rawPartitions, (list, tuple)):

				partitionColumns = [str(col).strip() for col in rawPartitions]

			else:

				partitionColumns = []

			# Build writer with chained calls
			writer = targetDataFrame.write.format(fileFormat).mode(effectiveMode).options(**writeOptions)

			if (len(partitionColumns) > 0):

				writer = writer.partitionBy(*partitionColumns)

			writer.save(fullpath)

			return self

		except Exception as error:

			raise error

	def upsert (self, destination: str, primaryKeys, dataframe: SparkDataFrame = None, trackDeletes: bool = False, deleteColumn: str = 'deleted_at') -> 'DataFramer':
		'''
		Atomic MERGE operation for Delta Lake tables with optional soft delete tracking
		destination:str - Target URI / path of the Delta table
		primaryKeys:list|str - Key column(s) for the merge condition
		dataframe:SparkDataFrame - Source DataFrame (defaults to self.dataframe)
		trackDeletes:bool - Enables logical deletion tracking (whenNotMatchedBySourceUpdate)
		deleteColumn:str - Column name for soft delete timestamp
		'''

		if (not destination) or (not isinstance(destination, str)):

			raise ValueError('Destination must be a non-empty string!')

		if not primaryKeys:

			raise ValueError('primaryKeys must be informed!')

		if isinstance(primaryKeys, str):

			keys = [primaryKeys.strip()]

		elif isinstance(primaryKeys, (list, tuple)):

			keys = [str(pk).strip() for pk in primaryKeys if str(pk).strip()]

		else:

			raise ValueError('primaryKeys must be a string or list/tuple of strings!')

		if len(keys) == 0:

			raise ValueError('primaryKeys must contain at least one valid column name!')

		sourceDataFrame = dataframe if isinstance(dataframe, SparkDataFrame) else self.dataframe

		if not sourceDataFrame:

			raise ValueError('Cannot perform upsert: DataFramer has no active DataFrame')

		mergeCondition = ' AND '.join([f'target.{pk} = source.{pk}' for pk in keys])

		try:

			deltaTable = DeltaTable.forPath(self._spark, destination)

			mergeBuilder = deltaTable.alias('target').merge(sourceDataFrame.alias('source'), mergeCondition).whenMatchedUpdateAll().whenNotMatchedInsertAll()

			if trackDeletes:

				mergeBuilder = mergeBuilder.whenNotMatchedBySourceUpdate(condition = f'target.{deleteColumn} IS NULL', set = {f'target.{deleteColumn}': F.current_timestamp()})

			mergeBuilder.execute()

		except AnalysisException:

			sourceDataFrame.write.format('delta').save(destination)

		except Exception as error:

			raise error

		return self

	def deduplicate (self, primaryKeys, timestampColumn: str, dataframe: SparkDataFrame = None) -> 'DataFramer':
		'''
		Deterministic deduplication keeping the most recent version
		primaryKeys:list|str - Key column(s) for partitioning
		timestampColumn:str - Column name representing the record timestamp
		dataframe:SparkDataFrame - Target DataFrame (defaults to self.dataframe)
		'''

		if not primaryKeys:

			raise ValueError('primaryKeys must be informed!')

		if isinstance(primaryKeys, str):

			keys = [primaryKeys.strip()]

		elif isinstance(primaryKeys, (list, tuple)):

			keys = [str(pk).strip() for pk in primaryKeys if str(pk).strip()]

		else:

			raise ValueError('primaryKeys must be a string or list/tuple of strings!')

		if len(keys) == 0:

			raise ValueError('primaryKeys must contain at least one valid column name!')

		if (not timestampColumn) or (not isinstance(timestampColumn, str)):

			raise ValueError('timestampColumn must be a non-empty string!')

		targetDataFrame = dataframe if isinstance(dataframe, SparkDataFrame) else self.dataframe

		if not targetDataFrame:

			raise ValueError('Cannot perform deduplicate: DataFramer has no active DataFrame')

		try:

			deduplicationWindow = Window.partitionBy(keys).orderBy(F.col(timestampColumn).desc(), F.col('tiebreak').desc())

			deduplicatedDataFrame = targetDataFrame.withColumn('tiebreak', F.monotonically_increasing_id()).withColumn('rank', F.rank().over(deduplicationWindow)).filter(F.col('rank') == 1).drop('rank', 'tiebreak')

			if dataframe is None:

				self.dataframe = deduplicatedDataFrame

			return self

		except Exception as error:

			raise error

	def loadDataFrameNative (self, fullpath, arguments):
		'''
		'''

		return self._spark.read.load(fullpath, **arguments)

	def convertFrom (self, dataframe: PandasDataFrame, origin: str = 'pandas', intConstant: int = -1234567) -> 'DataFramer':
		'''
		Converts external data (such as Pandas 2+ DataFrames) into a Spark DataFrame
		dataframe:PandasDataFrame - Source DataFrame to convert
		origin:str - Source format (supported: 'pandas')
		intConstant:int - Sentinel value to preserve integer nullability during PyArrow conversion
		'''

		if (not origin) or (origin.lower() != 'pandas'):

			raise ValueError("Origin '%s' is not supported. Supported origins: ['pandas']" % origin)

		if (dataframe is None) or (not isinstance(dataframe, PandasDataFrame)):

			raise ValueError('dataframe must be an instance of pandas.DataFrame')

		try:

			dfCopy = dataframe.copy()

			fields = []

			hasIntReplacements = False

			for colName, dtype in dfCopy.dtypes.items():

				dtypeStr = str(dtype).lower()

				if ('int' in dtypeStr) or ('integer' in dtypeStr):

					if ('64' in dtypeStr) or (dtypeStr == 'int'):

						sparkType = LongType()

						dfCopy[colName] = dfCopy[colName].fillna(intConstant).astype('int64')

					else:

						sparkType = IntegerType()

						dfCopy[colName] = dfCopy[colName].fillna(intConstant).astype('int32')

					hasIntReplacements = True

				elif ('float' in dtypeStr) or ('double' in dtypeStr):

					sparkType = FloatType() if '32' in dtypeStr else DoubleType()

				elif ('datetime' in dtypeStr) or ('timestamp' in dtypeStr):

					sparkType = TimestampType()

				else:

					sparkType = StringType()

				fields.append(StructField(str(colName), sparkType, True))

			schema = StructType(fields)

			data = dfCopy.values.tolist()

			sparkDf = self._spark.createDataFrame(data, schema = schema)

			if hasIntReplacements:

				sparkDf = sparkDf.replace(intConstant, None)

			self.dataframe = sparkDf

			return self

		except Exception as error:

			raise error

	def convertTo (self, target: str = 'pandas') -> PandasDataFrame:
		'''
		Converts the current Spark DataFrame to the target format
		target:str - Target format (supported: 'pandas')
		'''

		if (not target) or (target.lower() != 'pandas'):

			raise ValueError("Target '%s' is not supported. Supported targets: ['pandas']" % target)

		if not self.dataframe:

			raise ValueError('Cannot convert to %s: DataFramer has no active DataFrame' % target)

		try:

			return self.dataframe.toPandas()

		except Exception as error:

			raise error

	def to (self, target: str = 'pandas') -> PandasDataFrame:
		'''
		Alias for convertTo
		'''

		return self.convertTo(target)

	def to_list (self):

		if self.dataframe:

			if isinstance(self.dataframe, SparkDataFrame):

				return self.dataframe.collect()

			elif isinstance(self.dataframe, PandasDataFrame):

				return self.dataframe.values.tolist()

			else:

				return []

		else:

			raise ValueError('Cannot convert to Python List something that does not exist')

		return self

	def flatten (self, columns = None, separator: str = '_', explodeArrays: bool = False, maxDepth: int = None, dataframe: SparkDataFrame = None) -> 'DataFramer':
		'''
		Structured in-memory flattening for nested StructType and ArrayType fields
		columns:list|str - Specific columns to flatten (defaults to all)
		separator:str - Separator between parent and child column names (default '_')
		explodeArrays:bool - Whether to explode ArrayType fields using explode_outer
		maxDepth:int - Maximum depth of flattening iterations
		dataframe:SparkDataFrame - Target DataFrame (defaults to self.dataframe)
		'''

		targetDataFrame = dataframe if isinstance(dataframe, SparkDataFrame) else self.dataframe

		if not targetDataFrame:

			raise ValueError('Cannot perform flatten: DataFramer has no active DataFrame')

		targetColumns = None

		if columns is not None:

			if isinstance(columns, str):

				targetColumns = [columns.strip()]

			elif isinstance(columns, (list, tuple)):

				targetColumns = [str(col).strip() for col in columns if str(col).strip()]

			else:

				raise ValueError('columns must be a string or list/tuple of strings!')

		try:

			currentDataFrame = targetDataFrame

			currentDepth = 0

			activeColumns = targetColumns.copy() if targetColumns is not None else None

			while True:

				if (maxDepth is not None) and isinstance(maxDepth, int) and (currentDepth >= maxDepth):

					break

				fields = currentDataFrame.schema.fields

				structFields = [f for f in fields if isinstance(f.dataType, StructType) and ((activeColumns is None) or (f.name in activeColumns))]

				arrayFields = [f for f in fields if isinstance(f.dataType, ArrayType) and ((activeColumns is None) or (f.name in activeColumns))] if explodeArrays else []

				if (len(structFields) == 0) and (len(arrayFields) == 0):

					break

				if len(arrayFields) > 0:

					for arrayField in arrayFields:

						currentDataFrame = currentDataFrame.withColumn(arrayField.name, F.explode_outer(F.col(arrayField.name)))

					fields = currentDataFrame.schema.fields

					structFields = [f for f in fields if isinstance(f.dataType, StructType) and ((activeColumns is None) or (f.name in activeColumns))]

				if len(structFields) > 0:

					selectExpressions = []

					newActiveColumns = set(activeColumns) if activeColumns is not None else None

					for field in fields:

						if field in structFields:

							if newActiveColumns is not None:

								newActiveColumns.discard(field.name)

							for childField in field.dataType.fields:

								newColName = f'{field.name}{separator}{childField.name}'

								selectExpressions.append(F.col(f'{field.name}.{childField.name}').alias(newColName))

								if newActiveColumns is not None:

									newActiveColumns.add(newColName)

						else:

							selectExpressions.append(F.col(field.name))

					currentDataFrame = currentDataFrame.select(*selectExpressions)

					if activeColumns is not None:

						activeColumns = list(newActiveColumns)

				currentDepth += 1

			self.dataframe = currentDataFrame

			return self

		except Exception as error:

			raise error

	def sanitizeColumns (self, dataframe: SparkDataFrame = None) -> 'DataFramer':
		'''
		Sanitizes column names in-memory, discarding blank or whitespace-only columns
		dataframe:SparkDataFrame - Target DataFrame (defaults to self.dataframe)
		'''

		targetDataFrame = dataframe if isinstance(dataframe, SparkDataFrame) else self.dataframe

		if not targetDataFrame:

			raise ValueError('Cannot perform sanitizeColumns: DataFramer has no active DataFrame')

		try:

			validColumns = [col for col in targetDataFrame.columns if col and col.strip()]

			if len(validColumns) == 0:

				raise ValueError('All columns in DataFrame are empty or whitespace!')

			filteredDataFrame = targetDataFrame.select(*validColumns)

			sanitizedNames = [sanitize(col) for col in validColumns]

			resultDataFrame = filteredDataFrame.toDF(*sanitizedNames)

			self.dataframe = resultDataFrame

			return self

		except Exception as error:

			raise error

	def enforce (self, schema: list, fallback: str = 'string', dataframe: SparkDataFrame = None) -> 'DataFramer':
		'''
		Enforces a strict schema contract with missing column injection and fallback type casting
		schema:list - List of dicts with 'source', 'target', and 'type' keys
		fallback:str - Fallback DataType when casting fails (default 'string')
		dataframe:SparkDataFrame - Target DataFrame (defaults to self.dataframe)
		'''

		if (not schema) or (not isinstance(schema, (list, tuple))) or (len(schema) == 0):

			raise ValueError('schema must be a non-empty list of dictionaries!')

		for index, item in enumerate(schema):

			if (not isinstance(item, dict)):

				raise ValueError('schema item at index %s must be a dictionary!' % index)

			if ('source' not in item) or ('target' not in item) or ('type' not in item):

				raise ValueError('schema item at index %s must contain keys: source, target, type!' % index)

			if (not item['source']) or (not item['target']) or (not item['type']):

				raise ValueError('schema item at index %s has empty source, target or type!' % index)

		targetDataFrame = dataframe if isinstance(dataframe, SparkDataFrame) else self.dataframe

		if not targetDataFrame:

			raise ValueError('Cannot perform enforce: DataFramer has no active DataFrame')

		try:

			currentDataFrame = targetDataFrame

			availableColumns = set(currentDataFrame.columns)

			# Ensure all source columns exist
			for item in schema:

				sourceCol = str(item['source']).strip()

				if sourceCol not in availableColumns:

					currentDataFrame = currentDataFrame.withColumn(sourceCol, F.lit(None))

					availableColumns.add(sourceCol)

			# Build projections with type casting and fallback
			selectExpressions = []

			for item in schema:

				sourceCol = str(item['source']).strip()

				targetCol = str(item['target']).strip()

				targetType = item['type']

				try:

					castExpr = F.col(sourceCol).cast(targetType).alias(targetCol)

					currentDataFrame.select(castExpr)

					selectExpressions.append(castExpr)

				except Exception:

					fallbackExpr = F.col(sourceCol).cast(fallback).alias(targetCol)

					selectExpressions.append(fallbackExpr)

			resultDataFrame = currentDataFrame.select(*selectExpressions)

			self.dataframe = resultDataFrame

			return self

		except Exception as error:

			raise error

	def view (self, name: str, dataframe: SparkDataFrame = None) -> 'DataFramer':
		'''
		Registers the current or specified DataFrame as a Temporary View in the SparkSession
		name:str - Name of the temporary view
		dataframe:SparkDataFrame - Target DataFrame (defaults to self.dataframe)
		'''

		if (not name) or (not isinstance(name, str)) or (not name.strip()):

			raise ValueError('View name must be a non-empty string!')

		targetDataFrame = dataframe if isinstance(dataframe, SparkDataFrame) else self.dataframe

		if not targetDataFrame:

			raise ValueError('Cannot create view: DataFramer has no active DataFrame')

		try:

			targetDataFrame.createOrReplaceTempView(name.strip())

			return self

		except Exception as error:

			raise error

	def latest (self, column: str, dataframe: SparkDataFrame = None) -> 'DataFramer':
		'''
		Filters the DataFrame keeping only records with the maximum value of the specified column
		column:str - Column name to find the maximum value
		dataframe:SparkDataFrame - Target DataFrame (defaults to self.dataframe)
		'''

		if (not column) or (not isinstance(column, str)) or (not column.strip()):

			raise ValueError('Column name must be a non-empty string!')

		targetDataFrame = dataframe if isinstance(dataframe, SparkDataFrame) else self.dataframe

		if not targetDataFrame:

			raise ValueError('Cannot perform latest: DataFramer has no active DataFrame')

		try:

			colName = column.strip()

			maxValue = targetDataFrame.select(F.max(F.col(colName))).collect()[0][0]

			resultDataFrame = targetDataFrame.filter(F.col(colName) == maxValue)

			self.dataframe = resultDataFrame

			return self

		except Exception as error:

			raise error

	def statistics (self, metric: str = 'empty', columns = None, dataframe: SparkDataFrame = None, arguments: dict = None) -> dict:
		'''
		Extracts data quality metrics - for each key returns: passed, passedPercentage, reproved, reprovedPercentage (rows)
		metric:str - Quality metric to compute:
			'empty' - reproved when null, NaN, blank or the texts 'null'/'none' - key: column
			'complete' - reproved when null - key: column
			'domain' - reproved when out of arguments['values'] (null passes only when None is in values) - key: column
			'regex' - reproved when it does not match arguments['pattern'] (null passes only when arguments['nullable'] is True) - key: column
			'expression' - reproved when the SQL arguments['expression'] is not true for the row - key: the expression
			'duplicated' - reproved when the combination of columns already appeared (exceeding repetitions) - key: columns joined by comma
		columns:list|str - Columns to evaluate (defaults to all columns)
		dataframe:SparkDataFrame - Target DataFrame (defaults to self.dataframe)
		arguments:dict - Metric arguments: values:list (domain), pattern:str and nullable:bool (regex), expression:str (expression)
		Time O(rows) - one aggregation ('duplicated' adds a distinct, with shuffle), Space O(columns) in the driver
		'''

		supportedMetrics = ['empty', 'complete', 'domain', 'regex', 'expression', 'duplicated']

		targetDataFrame = dataframe if isinstance(dataframe, SparkDataFrame) else self.dataframe

		if not targetDataFrame:

			raise ValueError('Cannot compute statistics: DataFramer has no active DataFrame')

		if (not metric) or (not isinstance(metric, str)) or (metric.lower() not in supportedMetrics):

			raise ValueError("Metric '%s' is not supported. Supported metrics: %s" % (metric, supportedMetrics))

		metric = metric.lower()

		if columns is None:

			targetColumns = list(targetDataFrame.columns)

		elif isinstance(columns, str):

			targetColumns = [columns.strip()]

		elif isinstance(columns, (list, tuple)):

			targetColumns = [str(c).strip() for c in columns if str(c).strip()]

		else:

			raise ValueError('columns must be a string or list/tuple of strings!')

		if (arguments is not None) and (not isinstance(arguments, dict)):

			raise ValueError('arguments must be a dictionary or None!')

		metricArguments = arguments if isinstance(arguments, dict) else {}

		if metric == 'domain':

			values = metricArguments.get('values')

			if (not isinstance(values, (list, tuple, set))) or (len(values) == 0):

				raise ValueError("Metric 'domain' requires arguments['values'] as a non-empty list!")

		if metric == 'regex':

			pattern = metricArguments.get('pattern')

			if (not pattern) or (not isinstance(pattern, str)):

				raise ValueError("Metric 'regex' requires arguments['pattern'] as a non-empty string!")

		if metric == 'expression':

			expression = metricArguments.get('expression')

			if (not expression) or (not isinstance(expression, str)) or (not expression.strip()):

				raise ValueError("Metric 'expression' requires arguments['expression'] as a non-empty string!")

		try:

			totalRows = targetDataFrame.count()

			reprovedRows = {}

			if metric == 'duplicated':

				distinctRows = targetDataFrame.select(*targetColumns).distinct().count()

				reprovedRows[','.join(targetColumns)] = totalRows - distinctRows

			elif metric == 'expression':

				reprovedCondition = ~F.coalesce(F.expr(expression), F.lit(False))

				aggResult = targetDataFrame.select(F.count(F.when(reprovedCondition, True))).collect()[0]

				reprovedRows[expression.strip()] = aggResult[0]

			else:

				dtypesDict = dict(targetDataFrame.dtypes)

				aggExprs = []

				for c in targetColumns:

					if metric == 'empty':

						reprovedCondition = (
							F.col(c).isNull() |
							(isnan(F.col(c)) if dtypesDict.get(c) in ['double', 'float'] else F.lit(False)) |
							(F.trim(F.col(c).cast('string')) == '') |
							(F.lower(F.col(c).cast('string')).isin('null', 'none'))
						)

					elif metric == 'complete':

						reprovedCondition = F.col(c).isNull()

					elif metric == 'domain':

						allowedValues = [value for value in values if value is not None]

						reprovedCondition = F.col(c).isNotNull()

						if len(allowedValues) > 0:

							reprovedCondition = F.col(c).isNotNull() & (~F.col(c).isin(allowedValues))

						if len(allowedValues) == len(values):

							reprovedCondition = reprovedCondition | F.col(c).isNull()

					elif metric == 'regex':

						reprovedCondition = F.col(c).isNotNull() & (~F.col(c).cast('string').rlike(pattern))

						if metricArguments.get('nullable') != True:

							reprovedCondition = reprovedCondition | F.col(c).isNull()

					aggExprs.append(F.count(F.when(reprovedCondition, True)))

				aggResult = targetDataFrame.select(*aggExprs).collect()[0]

				for (index, c) in enumerate(targetColumns):

					reprovedRows[c] = aggResult[index]

			metricsResult = {}

			for (key, reproved) in reprovedRows.items():

				passed = totalRows - reproved

				passedPercentage = 0.0

				reprovedPercentage = 0.0

				if totalRows > 0:

					passedPercentage = round((passed / totalRows) * 100, 2)

					reprovedPercentage = round((reproved / totalRows) * 100, 2)

				metricsResult[key] = {
					'passed': passed,
					'passedPercentage': passedPercentage,
					'reproved': reproved,
					'reprovedPercentage': reprovedPercentage
				}

			return metricsResult

		except Exception as error:

			raise error
