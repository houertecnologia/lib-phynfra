# -*- coding: utf-8 -*-

# JDBC scheme (jdbc:<scheme>:...) -> driver class
DRIVERS = {
	'postgresql': 'org.postgresql.Driver',
	'redshift': 'com.amazon.redshift.jdbc42.Driver',
	'sqlserver': 'com.microsoft.sqlserver.jdbc.SQLServerDriver',
	'mysql': 'com.mysql.cj.jdbc.Driver',
	'sqlite': 'org.sqlite.JDBC',
	'oracle': 'oracle.jdbc.OracleDriver',
	'athena': 'com.amazon.athena.jdbc.AthenaDriver'
}

def jdbcDriver (url: str) -> str:
	'''
	Resolve the JDBC driver class from the URL scheme (jdbc:<scheme>:...) using DRIVERS
	url:str - JDBC URL
	Time O(1), Space O(1)
	'''

	parts = str(url).strip().split(':')

	scheme = ''

	if len(parts) > 2:

		scheme = parts[1].lower()

	if scheme not in DRIVERS:

		raise ValueError('Unknown JDBC scheme: %s. Expected one of: %s (or pass "driver" in arguments)' % (scheme, list(DRIVERS.keys())))

	return DRIVERS[scheme]

def isJdbc (fullpath: str) -> bool:
	'''
	Check if the URI is a JDBC URL (jdbc:<scheme>:...)
	fullpath:str - URI
	Time O(1), Space O(1)
	'''

	if not isinstance(fullpath, str):

		return False

	return fullpath.strip().lower().startswith('jdbc:')
