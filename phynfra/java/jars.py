# -*- coding: utf-8 -*-

import os
import urllib.request

from urllib.parse import urlparse

# Built-in packages (name -> Maven coordinate), pre-warmed in the Docker image
PACKAGES = {
	'delta': 'io.delta:delta-spark_4.2_2.13:4.5.0',
	's3': 'org.apache.hadoop:hadoop-aws:3.5.0',
	'postgresql': 'org.postgresql:postgresql:42.7.15',
	'redshift': 'com.amazon.redshift:redshift-jdbc42:2.3.0',
	'sqlserver': 'com.microsoft.sqlserver:mssql-jdbc:13.6.3.jre11',
	'mysql': 'com.mysql:mysql-connector-j:26.10.0',
	'sqlite': 'org.xerial:sqlite-jdbc:3.55.0.0',
	'oracle': 'com.oracle.database.jdbc:ojdbc11:23.26.4.0.0',
	'mongodb': 'org.mongodb.spark:mongo-spark-connector_2.13:11.2.0'
}

# Built-in jars outside Maven (name -> URL), pre-warmed in the Docker image
JARS = {
	'athena': 'https://aws-analytics-downloads-us-east-1.s3.us-east-1.amazonaws.com/athena/JDBC/3.8.2/athena-jdbc-3.8.2-with-dependencies.jar'
}

# Ivy cache directory (Maven packages and downloaded jars); override with PHYNFRA_IVY
IVY = os.path.join(os.path.expanduser('~'), '.phynfra', 'ivy')

def ivyDirectory (configuration: dict = None) -> str:
	'''
	Resolve the jar cache directory: configuration 'spark.jars.ivy' > PHYNFRA_IVY > ~/.phynfra/ivy
	configuration:dict - Spark configurations
	Time O(1), Space O(1)
	'''

	directory = IVY

	if os.environ.get('PHYNFRA_IVY'):

		directory = os.environ.get('PHYNFRA_IVY')

	if isinstance(configuration, dict) and configuration.get('spark.jars.ivy'):

		directory = configuration.get('spark.jars.ivy')

	directory = os.path.expanduser(str(directory).strip())

	return os.path.abspath(directory)

def mergeJars (*values) -> list:
	'''
	Merge comma-separated strings and lists into one list, without duplicates, keeping order
	values:str|list - Each one is a comma-separated string or a list (None and empty are ignored)
	Time O(n), Space O(n) - n = total of items
	'''

	merged = {}

	for value in values:

		if not value:

			continue

		items = value

		if isinstance(value, str):

			items = value.split(',')

		for item in items:

			item = str(item).strip()

			if item:

				merged[item] = True

	return list(merged.keys())

def cacheJar (url: str, directory: str) -> str:
	'''
	Download a jar by URL into the cache directory, only once - returns the local full path
	url:str - Jar URL
	directory:str - Cache directory (full path)
	Time O(size) on first call and O(1) afterwards, Space O(block) in memory
	'''

	filename = os.path.basename(urlparse(url).path)

	target = os.path.join(directory, filename)

	if os.path.isfile(target):

		return target

	os.makedirs(directory, exist_ok = True)

	partial = '%s.%s.part' % (target, os.getpid())

	try:

		with urllib.request.urlopen(url) as response:

			with open(partial, 'wb') as output:

				while True:

					block = response.read(1048576)

					if not block:

						break

					output.write(block)

		os.replace(partial, target)

	finally:

		if os.path.exists(partial):

			os.remove(partial)

	return target

def resolveJars (configuration: dict = None) -> dict:
	'''
	Build spark.jars.packages, spark.jars and spark.jars.ivy: built-in (PACKAGES, JARS) + project ones from configuration
	configuration:dict - Spark configurations ('spark.jars.packages' and 'spark.jars' are added to the built-in ones)
	Time O(p + j), Space O(p + j) - p = packages, j = jars
	'''

	if not isinstance(configuration, dict):

		configuration = {}

	ivy = ivyDirectory(configuration)

	directory = os.path.join(ivy, 'jars')

	jars = []

	for url in JARS.values():

		jars.append(cacheJar(url, directory))

	packages = mergeJars(list(PACKAGES.values()), configuration.get('spark.jars.packages'))

	jars = mergeJars(jars, configuration.get('spark.jars'))

	return {
		'spark.jars.ivy': ivy,
		'spark.jars.packages': ','.join(packages),
		'spark.jars': ','.join(jars)
	}
