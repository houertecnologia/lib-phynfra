# -*- coding: utf-8 -*-

from phynfra.atomic.http import Fetcher

import base64
import json

class Sendgrid ():
	'''
	SendGrid API Client to send e-mails (https://www.twilio.com/docs/sendgrid/api-reference/mail-send/mail-send)
	'''

	def __init__ (self, apiKey: str):
		'''
		apiKey:str - SendGrid API Key
		'''

		if (not apiKey) or (not isinstance(apiKey, str)) or (not apiKey.strip()):

			raise ValueError('apiKey must be a non-empty string')

		self.apiKey = apiKey.strip()

		self.endpoint = 'https://api.sendgrid.com'

	def __addresses (self, value, name: str, required: bool = False) -> list:
		'''
		Normalizes an e-mail or a list of e-mails into the SendGrid format
		value:str|list - One e-mail or a list of e-mails
		name:str - Argument name (for error messages)
		required:bool - Raises when empty
		Time O(n), Space O(n) - n = e-mails
		'''

		if value is None:

			value = []

		if isinstance(value, str):

			value = [value]

		if not isinstance(value, (list, tuple, set)):

			raise ValueError('%s must be an e-mail or a list of e-mails' % name)

		output = []

		for address in value:

			if (not isinstance(address, str)) or ('@' not in address):

				raise ValueError('%s has an invalid e-mail: %s' % (name, address))

			output.append({
				'email': address.strip()
			})

		if (required == True) and (len(output) == 0):

			raise ValueError('%s must have at least one e-mail' % name)

		return output

	def send (self, sender: str, to, subject: str, body: str, html: bool = False, cc = None, bcc = None, reply: str = None, attachments: list = None) -> str:
		'''
		Sends an e-mail - returns the SendGrid message identifier (X-Message-Id)
		sender:str - From e-mail (must be a verified sender in SendGrid)
		to:str|list - One e-mail or a list of e-mails
		subject:str - Subject
		body:str - Content
		html:bool - Content is HTML (default False: plain text)
		cc:str|list - Optional copy
		bcc:str|list - Optional blind copy
		reply:str - Optional reply-to e-mail
		attachments:list - Optional list of dicts: filename:str, content:bytes|str, type:str (MIME, optional)
		Time O(recipients + attachments size), Space O(attachments size)
		'''

		if (not sender) or (not isinstance(sender, str)) or ('@' not in sender):

			raise ValueError('sender must be a valid e-mail')

		if (not subject) or (not isinstance(subject, str)) or (not subject.strip()):

			raise ValueError('subject must be a non-empty string')

		if (not body) or (not isinstance(body, str)):

			raise ValueError('body must be a non-empty string')

		if (reply is not None) and ((not isinstance(reply, str)) or ('@' not in reply)):

			raise ValueError('reply, if provided, must be a valid e-mail')

		if (attachments is not None) and (not isinstance(attachments, (list, tuple))):

			raise ValueError('attachments, if provided, must be a list of dicts')

		personalization = {
			'to': self.__addresses(to, 'to', True)
		}

		copies = self.__addresses(cc, 'cc')

		if copies:

			personalization['cc'] = copies

		blindCopies = self.__addresses(bcc, 'bcc')

		if blindCopies:

			personalization['bcc'] = blindCopies

		contentType = 'text/plain'

		if html == True:

			contentType = 'text/html'

		message = {
			'personalizations': [
				personalization
			],
			'from': {
				'email': sender.strip()
			},
			'subject': subject.strip(),
			'content': [
				{
					'type': contentType,
					'value': body
				}
			]
		}

		if reply:

			message['reply_to'] = {
				'email': reply.strip()
			}

		if attachments:

			message['attachments'] = []

			for attachment in attachments:

				if (not isinstance(attachment, dict)) or (not attachment.get('filename')) or (attachment.get('content') is None):

					raise ValueError('Each attachment must be a dict with filename and content')

				content = attachment['content']

				if isinstance(content, str):

					content = content.encode('utf-8')

				item = {
					'filename': str(attachment['filename']),
					'content': base64.b64encode(content).decode('ascii'),
					'disposition': 'attachment'
				}

				if attachment.get('type'):

					item['type'] = str(attachment['type'])

				message['attachments'].append(item)

		headers = {
			'Authorization': 'Bearer %s' % self.apiKey,
			'Content-Type': 'application/json'
		}

		fetcher = Fetcher('%s/v3/mail/send' % self.endpoint, False)

		try:

			response = fetcher.fetch(verb = 'POST', payload = json.dumps(message, ensure_ascii = False).encode('utf-8'), headers = headers, timeout = 60)

		except Exception as fetchError:

			raise RuntimeError('Error sending e-mail through SendGrid') from fetchError

		if (not response) or (not response.get('ok')):

			statusCode = response.get('status') if response else 'Unknown'

			responseBody = response.get('response') if response else 'No response body'

			raise RuntimeError('Failed to send e-mail through SendGrid (status %s): %s' % (statusCode, responseBody))

		return response['headers'].get('X-Message-Id')
