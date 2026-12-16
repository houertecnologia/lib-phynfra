# -*- coding: utf-8 -*-

import os
import tempfile
import time

from urllib.parse import urlparse

from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions
from selenium.webdriver.support.ui import WebDriverWait

from phynfra.aws.s3 import S3
from phynfra.google.storage import Storage

class Browser ():
	'''
	Headless browser engine (Selenium + Chrome) - without any navigation rule
	Shortcuts: open, wait, fill, click, text, exists, download, rename, upload, screenshot (actions are chainable)
	driver gives the raw Selenium object - close is guaranteed when used as a context manager (with)
	'''

	STATES = (
		'present',
		'visible',
		'clickable',
		'gone'
	)

	def __init__ (self, downloads = None, credentials = None, width = 1920, height = 3000, timeout = 25, binary = None, driver = None):
		'''
		downloads:str - Download folder - default: None (a new temporary folder)
		credentials:dict - Used by upload - s3://: region, accessKey, secretKey | gs://: accessToken - default: None
		width:int - Window width, in pixels - default: 1920
		height:int - Window height, in pixels - default: 3000
		timeout:float - Default wait of every shortcut, in seconds - default: 25
		binary:str - Chrome path - default: None (PHYNFRA_CHROME environment variable, otherwise found by Selenium Manager)
		driver:str - Chromedriver path - default: None (PHYNFRA_CHROMEDRIVER environment variable, otherwise found by Selenium Manager)
		Time O(1), Space O(1)
		'''

		if credentials is None:

			credentials = {}

		if not isinstance(credentials, dict):

			raise ValueError('credentials must be a dict!')

		if isinstance(width, bool) or isinstance(height, bool) or (not isinstance(width, int)) or (not isinstance(height, int)) or width <= 0 or height <= 0:

			raise ValueError('width and height must be positive integers, in pixels!')

		if isinstance(timeout, bool) or (not isinstance(timeout, (int, float))) or timeout <= 0:

			raise ValueError('timeout must be a positive number, in seconds!')

		if downloads is not None and ((not isinstance(downloads, str)) or (not downloads.strip())):

			raise ValueError('downloads must be a folder path!')

		if downloads is None:

			downloads = tempfile.mkdtemp(prefix = 'phynfra-browser-')

		self._credentials = credentials

		self._timeout = timeout

		self._downloads = os.path.abspath(os.path.expanduser(downloads))

		os.makedirs(self._downloads, exist_ok = True)

		self._known = self.__snapshot()

		self._driver = None

		binary = binary or os.environ.get('PHYNFRA_CHROME')

		driver = driver or os.environ.get('PHYNFRA_CHROMEDRIVER')

		options = Options()

		options.add_argument('--headless=new')

		options.add_argument('--no-sandbox')

		options.add_argument('--disable-dev-shm-usage')

		options.add_argument('--disable-gpu')

		options.add_argument('--window-size=%d,%d' % (width, height))

		options.add_experimental_option('prefs', {
			'download.default_directory': self._downloads,
			'download.prompt_for_download': False,
			'download.directory_upgrade': True,
			'safebrowsing.enabled': True
		})

		if binary:

			options.binary_location = binary

		try:

			service = Service(executable_path = driver) if driver else Service()

			self._driver = webdriver.Chrome(service = service, options = options)

		except Exception as startError:

			raise ValueError('Internal error starting Chrome - check binary (PHYNFRA_CHROME) and driver (PHYNFRA_CHROMEDRIVER)') from startError

	def __enter__ (self):
		'''
		'''

		return self

	def __exit__ (self, errorType, error, traceback):
		'''
		'''

		self.close()

		return False

	def __snapshot (self):
		'''
		Files of the download folder and when each one was modified - the identity of a file is its name + modification time
		Time O(files of the folder), Space O(files of the folder)
		'''

		output = {}

		for name in os.listdir(self._downloads):

			try:

				output[name] = os.stat(os.path.join(self._downloads, name)).st_mtime_ns

			except OSError:

				continue

		return output

	def __locator (self, selector):
		'''
		Selenium locator - XPath when the selector starts with /, otherwise CSS
		Time O(1), Space O(1)
		'''

		if (not isinstance(selector, str)) or (not selector.strip()):

			raise ValueError('selector must be a CSS selector or a XPath starting with /!')

		if selector.startswith('/'):

			return (By.XPATH, selector)

		return (By.CSS_SELECTOR, selector)

	def __url (self):
		'''
		Current URL, for the error messages
		Time O(1), Space O(1)
		'''

		try:

			return self.driver().current_url

		except Exception:

			return None

	def driver (self):
		'''
		Raw Selenium object
		Time O(1), Space O(1)
		'''

		if self._driver is None:

			raise ValueError('The Browser is closed!')

		return self._driver

	def downloads (self):
		'''
		Full path of the download folder
		Time O(1), Space O(1)
		'''

		return self._downloads

	def open (self, url):
		'''
		Opens a page
		url:str
		Time O(page), Space O(page) in the browser
		'''

		if (not isinstance(url, str)) or (not url.strip()):

			raise ValueError('url must be a non empty string!')

		try:

			self.driver().get(url)

		except ValueError:

			raise

		except Exception as openError:

			raise ValueError('Internal error opening %s' % url) from openError

		return self

	def wait (self, selector, state = 'visible', timeout = None):
		'''
		Waits for an element and returns it (True when state is gone)
		selector:str - CSS selector, or XPath when it starts with /
		state:str - present, visible, clickable or gone - default: visible
		timeout:float - Seconds - default: None (timeout of the constructor)
		Time O(timeout), Space O(1)
		'''

		locator = self.__locator(selector)

		if state not in self.STATES:

			raise ValueError('state must be one of: %s' % ', '.join(self.STATES))

		if timeout is None:

			timeout = self._timeout

		if isinstance(timeout, bool) or (not isinstance(timeout, (int, float))) or timeout <= 0:

			raise ValueError('timeout must be a positive number, in seconds!')

		conditions = {
			'present': expected_conditions.presence_of_element_located,
			'visible': expected_conditions.visibility_of_element_located,
			'clickable': expected_conditions.element_to_be_clickable,
			'gone': expected_conditions.invisibility_of_element_located
		}

		try:

			return WebDriverWait(self.driver(), timeout).until(conditions[state](locator))

		except ValueError:

			raise

		except Exception as waitError:

			raise ValueError('Element "%s" was not %s after %s second(s) at %s' % (selector, state, timeout, self.__url())) from waitError

	def fill (self, selector, value, clear = True):
		'''
		Waits for a field and types the value
		selector:str - CSS selector, or XPath when it starts with /
		value:str
		clear:bool - Empties the field first - default: True
		Time O(timeout + value), Space O(1)
		'''

		if not isinstance(value, str):

			raise ValueError('value must be a string!')

		element = self.wait(selector, state = 'visible')

		try:

			if clear is True:

				element.clear()

			element.send_keys(value)

		except Exception as fillError:

			raise ValueError('Internal error filling "%s" at %s' % (selector, self.__url())) from fillError

		return self

	def click (self, selector, retries = 3):
		'''
		Waits for an element to be clickable and clicks it - tries again when the click fails
		selector:str - CSS selector, or XPath when it starts with /
		retries:int - Number of attempts - default: 3
		Time O(retries * timeout), Space O(1)
		'''

		if isinstance(retries, bool) or (not isinstance(retries, int)) or retries < 1:

			raise ValueError('retries must be an integer starting at 1!')

		lastError = None

		for attempt in range(retries):

			try:

				self.wait(selector, state = 'clickable').click()

				return self

			except Exception as clickError:

				lastError = clickError

				if self._driver is None:

					break

				time.sleep(0.5)

		raise ValueError('Could not click "%s" after %d attempt(s) at %s' % (selector, retries, self.__url())) from lastError

	def text (self, selector):
		'''
		Text of an element - waits for it to be visible
		selector:str - CSS selector, or XPath when it starts with /
		Time O(timeout), Space O(text)
		'''

		element = self.wait(selector, state = 'visible')

		try:

			return element.text

		except Exception as textError:

			raise ValueError('Internal error reading "%s" at %s' % (selector, self.__url())) from textError

	def exists (self, selector):
		'''
		Checks if an element is in the page right now, without waiting - returns True or False
		selector:str - CSS selector, or XPath when it starts with /
		Time O(page), Space O(1)
		'''

		locator = self.__locator(selector)

		try:

			return len(self.driver().find_elements(*locator)) > 0

		except ValueError:

			raise

		except Exception as existsError:

			raise ValueError('Internal error looking for "%s" at %s' % (selector, self.__url())) from existsError

	def download (self, timeout = 120):
		'''
		Waits for a download to finish and returns the full path of the new file
		A file is new when its name + modification time was not in the folder at the constructor or at the previous download
		timeout:float - Seconds - default: 120
		Time O(timeout / interval * files of the folder), Space O(files of the folder)
		'''

		if isinstance(timeout, bool) or (not isinstance(timeout, (int, float))) or timeout <= 0:

			raise ValueError('timeout must be a positive number, in seconds!')

		limit = time.time() + timeout

		sizes = {}

		while time.time() < limit:

			current = self.__snapshot()

			partial = [name for name in current if name.endswith(('.crdownload', '.tmp')) or name.startswith('.')]

			for name in sorted(current):

				if name in partial or self._known.get(name) == current[name]:

					continue

				fullpath = os.path.join(self._downloads, name)

				try:

					size = os.path.getsize(fullpath)

				except OSError:

					continue

				if len(partial) == 0 and sizes.get(name) == (size, current[name]):

					self._known[name] = current[name]

					return fullpath

				sizes[name] = (size, current[name])

			time.sleep(0.5)

		raise ValueError('No download finished after %s second(s) in %s' % (timeout, self._downloads))

	def rename (self, path, name):
		'''
		Renames a downloaded file, in the same folder - returns the new full path
		path:str - Full path of the file
		name:str - New file name
		Time O(1), Space O(1)
		'''

		if (not isinstance(path, str)) or (not os.path.isfile(path)):

			raise ValueError('path must be an existing file: %s' % path)

		if (not isinstance(name, str)) or (not name.strip()) or os.path.basename(name) != name:

			raise ValueError('name must be a file name, without folders!')

		fullpath = os.path.join(os.path.dirname(os.path.abspath(path)), name)

		os.replace(path, fullpath)

		if os.path.dirname(fullpath) == self._downloads:

			self._known[name] = os.stat(fullpath).st_mtime_ns

		return fullpath

	def upload (self, path, target):
		'''
		Sends a file to S3 or Google Cloud Storage, with the credentials of the constructor - returns the target
		path:str - Full path of the file
		target:str - S3 URI (s3:// or s3a://) or Google Cloud Storage URI (gs://)
		Time O(size), Space O(block)
		'''

		if (not isinstance(path, str)) or (not os.path.isfile(path)):

			raise ValueError('path must be an existing file: %s' % path)

		if (not isinstance(target, str)) or (not target.startswith(('s3://', 's3a://', 'gs://'))):

			raise ValueError('target must be a S3 URI or a Google Cloud Storage URI!')

		parsed = urlparse(target)

		if target.startswith('gs://'):

			if not isinstance(self._credentials.get('accessToken'), str) or self._credentials.get('accessToken') == '':

				raise ValueError('credentials must have accessToken to use the Google Cloud Storage URI: %s' % target)

			storage = Storage(
				accessToken = self._credentials['accessToken']
			)

			storage.upload(path = path, bucket = parsed.netloc, keyPrefix = parsed.path.lstrip('/'))

			return target

		for name in ('region', 'accessKey', 'secretKey'):

			if not isinstance(self._credentials.get(name), str) or self._credentials.get(name) == '':

				raise ValueError('credentials must have region, accessKey and secretKey to use the S3 URI: %s' % target)

		s3 = S3(
			region = self._credentials['region'],
			accessKey = self._credentials['accessKey'],
			secretKey = self._credentials['secretKey']
		)

		s3.upload(path = path, bucket = parsed.netloc, keyPrefix = parsed.path.lstrip('/'))

		return target

	def screenshot (self, target = None):
		'''
		PNG of the current page - returns the bytes when target is None, otherwise the full path
		target:str - Local path - default: None
		Time O(pixels), Space O(pixels)
		'''

		try:

			content = self.driver().get_screenshot_as_png()

		except ValueError:

			raise

		except Exception as screenshotError:

			raise ValueError('Internal error taking the screenshot at %s' % self.__url()) from screenshotError

		if target is None:

			return content

		if (not isinstance(target, str)) or (not target.strip()):

			raise ValueError('target must be a local path!')

		fullpath = os.path.abspath(os.path.expanduser(target))

		os.makedirs(os.path.dirname(fullpath), exist_ok = True)

		with open(fullpath, 'wb') as fileHandler:

			fileHandler.write(content)

		return fullpath

	def close (self):
		'''
		Closes the browser - safe to call more than once
		Time O(1), Space O(1)
		'''

		if self._driver is None:

			return

		try:

			self._driver.quit()

		finally:

			self._driver = None
