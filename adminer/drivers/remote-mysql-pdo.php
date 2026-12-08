<?php

namespace RemoteMySql;

if (!interface_exists('\PDODriverInterface')) {
	eval('namespace { interface PDODriverInterface { public function connect(string $dsn, ?string $username = null, ?string $password = null, array $options = []): \PDO; } }');
}

interface TransportInterface
{
	public function request(array $payload): array;
}

final class RemotePDOException extends \PDOException
{
	public function __construct(string $message, array $errorInfo)
	{
		parent::__construct($message);
		$this->code = $errorInfo[0];
		$this->errorInfo = $errorInfo;
	}
}

final class HttpsTransport implements TransportInterface
{
	private $curl = null;

	public function __construct(private string $endpoint)
	{
		if (!preg_match('#^https://[^/]+(?:/.*)?$#i', $endpoint)
			|| str_contains($endpoint, '@')) {
			throw new \InvalidArgumentException('Remote MySQL endpoint must be an HTTPS URL without embedded credentials.');
		}
	}

	public function request(array $payload): array
	{
		$json = json_encode($payload, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE);
		if (strlen($json) > 2097152) {
			throw new \PDOException('Remote PDO request exceeds the 2 MiB limit.', 413);
		}
		if ($this->curl === null) {
			$curl = curl_init($this->endpoint);
			if ($curl === false) {
				throw new \PDOException('Cannot initialize remote PDO cURL transport.');
			}
			curl_setopt_array($curl, [
				CURLOPT_CUSTOMREQUEST => 'POST',
				CURLOPT_RETURNTRANSFER => true,
				CURLOPT_FOLLOWLOCATION => false,
				CURLOPT_CONNECTTIMEOUT => 10,
				CURLOPT_TIMEOUT => 20,
				CURLOPT_HTTPHEADER => ['Content-Type: application/json'],
				CURLOPT_SSL_VERIFYPEER => true,
				CURLOPT_SSL_VERIFYHOST => 2,
			]);
			$this->curl = $curl;
		}
		curl_setopt($this->curl, CURLOPT_POSTFIELDS, $json);
		$body = curl_exec($this->curl);
		$status = (int) curl_getinfo($this->curl, CURLINFO_HTTP_CODE);
		if ($body === false) {
			throw new \PDOException('Remote PDO HTTPS transport error.', $status);
		}
		if (!is_string($body) || strlen($body) > 16777216) {
			throw new \PDOException('Remote PDO response exceeds the 16 MiB limit.', 413);
		}
		$response = json_decode($body, true, 512, JSON_INVALID_UTF8_SUBSTITUTE);
		if ($status < 200 || $status >= 300) {
			throw new \PDOException('Remote PDO tunnel returned HTTP status ' . $status . '.', $status);
		}
		if (!is_array($response) || ($response['version'] ?? null) !== 1) {
			throw new \PDOException('Remote PDO tunnel returned an invalid response.', 502);
		}
		return $response;
	}
}

final class RemoteMySqlHttpsDriver implements \PDODriverInterface
{
	public function connect(
		string $dsn,
		?string $username = null,
		?string $password = null,
		array $options = []
	): \PDO {
		return new RemotePDO($dsn, $username, $password, $options);
	}
}

class RemotePDO extends \PDO
{
	private $transport;
	private $endpoint;
	private $host;
	private $port;
	private $database;
	private $charset;
	private $username;
	private $password;
	private $persistent;
	private $errmode;
	private $fetchMode;
	private $requestId = '';
	private $lastError = ['00000', null, null];
	private $lastInsertIdValue = null;

	public function __construct(string $dsn, ?string $username = null, ?string $password = null, ?array $options = null, ?TransportInterface $transport = null)
	{
		$options ??= [];
		$persistent = $options[\PDO::ATTR_PERSISTENT] ?? false;
		if (!is_bool($persistent)) {
			throw new \InvalidArgumentException('Remote PDO::ATTR_PERSISTENT must be a boolean.');
		}
		$parts = $this->parseDsn($dsn);
		$this->endpoint = $parts['endpoint'];
		$this->host = $parts['host'];
		$this->port = $parts['port'];
		$this->database = $parts['dbname'];
		$this->charset = $parts['charset'];
		$this->username = $username;
		$this->password = $password;
		$this->persistent = $persistent;
		$this->errmode = (int) ($options[\PDO::ATTR_ERRMODE] ?? \PDO::ERRMODE_EXCEPTION);
		$this->fetchMode = (int) ($options[\PDO::ATTR_DEFAULT_FETCH_MODE] ?? \PDO::FETCH_DEFAULT);
		$this->transport = $transport ?? new HttpsTransport($this->endpoint);
		if ($parts['connect']) {
			$response = $this->request('connect');
			if (($response['success'] ?? false) !== true) {
				$this->handleFailure($response);
			}
		}
	}

	private function parseDsn(string $dsn): array
	{
		$separator = strpos($dsn, ':');
		if ($separator === false || strtolower(substr($dsn, 0, $separator)) !== 'mysql+https') {
			throw new \InvalidArgumentException('Remote MySQL DSN must use mysql+https:.');
		}
		$parameters = [];
		foreach (explode(';', substr($dsn, $separator + 1)) as $item) {
			if ($item === '') {
				continue;
			}
			$equals = strpos($item, '=');
			if ($equals === false) {
				throw new \InvalidArgumentException('Invalid mysql+https DSN parameter.');
			}
			$name = strtolower(trim(substr($item, 0, $equals)));
			$value = trim(substr($item, $equals + 1));
			if ($name === '' || $value === '' || isset($parameters[$name])) {
				throw new \InvalidArgumentException('Invalid or duplicate mysql+https DSN parameter.');
			}
			$parameters[$name] = $value;
		}
		foreach (array_keys($parameters) as $name) {
			if (!in_array($name, ['endpoint', 'host', 'port', 'dbname', 'charset', 'connect'], true)) {
				throw new \InvalidArgumentException('Unknown mysql+https DSN parameter: ' . $name);
			}
		}
		if (!isset($parameters['endpoint'], $parameters['host'], $parameters['dbname'])) {
			throw new \InvalidArgumentException('mysql+https requires endpoint, host, and dbname.');
		}
		$port = isset($parameters['port']) ? filter_var($parameters['port'], FILTER_VALIDATE_INT) : 3306;
		if ($port === false || $port < 1 || $port > 65535) {
			throw new \InvalidArgumentException('Invalid MySQL port.');
		}
		$connect = filter_var($parameters['connect'] ?? false, FILTER_VALIDATE_BOOL, FILTER_NULL_ON_FAILURE);
		if ($connect === null) {
			throw new \InvalidArgumentException('Invalid mysql+https connect parameter.');
		}
		return [
			'endpoint' => $parameters['endpoint'],
			'host' => $parameters['host'],
			'port' => (int) $port,
			'dbname' => $parameters['dbname'],
			'charset' => $parameters['charset'] ?? 'utf8mb4',
			'connect' => $connect,
		];
	}

	private function request(string $action, $sql = null, array $params = []): array
	{
		$this->requestId = bin2hex(random_bytes(16));
		$response = $this->transport->request([
			'version' => 1,
			'requestId' => $this->requestId,
			'action' => $action,
			'connection' => [
				'host' => $this->host,
				'port' => $this->port,
				'dbname' => $this->database,
				'charset' => $this->charset,
				'username' => $this->username,
				'password' => $this->password,
				'persistent' => $this->persistent,
			],
			'sql' => $sql,
			'params' => $params,
		]);
		if (($response['requestId'] ?? null) !== $this->requestId) {
			throw new \PDOException('Remote PDO response requestId does not match.', 502);
		}
		return $response;
	}

	private function handleFailure(array $response): bool
	{
		$errorInfo = $response['errorInfo'] ?? null;
		if (!is_array($errorInfo) || count($errorInfo) !== 3) {
			throw new \PDOException('Remote PDO tunnel returned invalid error information.', 502);
		}
		$this->lastError = $errorInfo;
		$message = (string) ($errorInfo[2] ?? 'Remote PDO operation failed.');
		if ($this->errmode === \PDO::ERRMODE_EXCEPTION) {
			throw new RemotePDOException((string) ($response['errorCategory'] ?? 'protocol') . ': ' . $message, $this->lastError);
		}
		if ($this->errmode === \PDO::ERRMODE_WARNING) {
			trigger_error($message, E_USER_WARNING);
		}
		return true;
	}

	public function prepare(string $query, array $options = [])
	{
		return new RemotePDOStatement($this, $query, $this->fetchMode);
	}

	public function query(string $query, $fetchMode = null, ...$fetchModeArgs)
	{
		$statement = $this->prepare($query);
		return $statement && $statement->execute() ? $statement : false;
	}

	public function exec(string $statement)
	{
		$stmt = $this->prepare($statement);
		if (!$stmt || !$stmt->execute()) {
			return false;
		}
		return $stmt->columnCount() > 0 ? 0 : $stmt->rowCount();
	}

	public function lastInsertId(?string $name = null)
	{
		return $this->lastInsertIdValue;
	}

	public function quote(string $string, int $type = \PDO::PARAM_STR)
	{
		$response = $this->request('quote', $string);
		if (($response['success'] ?? false) !== true) {
			$this->handleFailure($response);
			return false;
		}
		return is_string($response['quote'] ?? null) ? $response['quote'] : false;
	}

	public function errorCode(): ?string
	{
		return $this->lastError[0];
	}

	public function errorInfo(): array
	{
		return $this->lastError;
	}

	public function getAttribute(int $attribute)
	{
		if ($attribute === \PDO::ATTR_ERRMODE) {
			return $this->errmode;
		}
		if ($attribute === \PDO::ATTR_DEFAULT_FETCH_MODE) {
			return $this->fetchMode;
		}
		if ($attribute === \PDO::ATTR_DRIVER_NAME) {
			return 'mysql';
		}
		if ($attribute === \PDO::ATTR_PERSISTENT) {
			return $this->persistent;
		}
		if ($attribute === \PDO::ATTR_SERVER_VERSION) {
			return 'remote-mysql';
		}
		return false;
	}

	public function setAttribute(int $attribute, $value): bool
	{
		if ($attribute === \PDO::ATTR_ERRMODE) {
			$this->errmode = (int) $value;
			return true;
		}
		if ($attribute === \PDO::ATTR_DEFAULT_FETCH_MODE) {
			$this->fetchMode = (int) $value;
			return true;
		}
		return false;
	}

	public function beginTransaction(): bool
	{
		throw new \BadMethodCallException('Remote PDO transactions are not supported.');
	}

	public function commit(): bool
	{
		throw new \BadMethodCallException('Remote PDO transactions are not supported.');
	}

	public function rollBack(): bool
	{
		throw new \BadMethodCallException('Remote PDO transactions are not supported.');
	}

	public function inTransaction(): bool
	{
		return false;
	}

	public function executeStatement(string $sql, array $params)
	{
		$response = $this->request('execute', $sql, $params);
		if (($response['success'] ?? false) !== true) {
			$this->handleFailure($response);
			return false;
		}
		$this->lastError = $response['errorInfo'] ?? ['00000', null, null];
		$this->lastInsertIdValue = isset($response['lastInsertId']) ? (string) $response['lastInsertId'] : null;
		return $response;
	}
}

class RemotePDOStatement extends \PDOStatement
{
	public $_offset = 0;
	public $num_rows = 0;
	private $pdo;
	private $boundValues = [];
	private $boundReferences = [];
	private $rows = [];
	private $columns = [];
	private $cursor = 0;
	private $fetchMode;
	private $rowCountValue = 0;
	private $lastError = ['00000', null, null];

	public function __construct(RemotePDO $pdo, string $query, int $fetchMode)
	{
		$this->pdo = $pdo;
		$this->queryString = $query;
		$this->fetchMode = $fetchMode;
	}

	public function bindValue($param, $value, int $type = \PDO::PARAM_STR): bool
	{
		$this->boundValues[$param] = ['value' => $value, 'type' => $type];
		unset($this->boundReferences[$param]);
		return true;
	}

	public function bindParam($param, &$var, int $type = \PDO::PARAM_STR, int $maxLength = 0, $driverOptions = null): bool
	{
		$this->boundReferences[$param] = ['ref' => &$var, 'type' => $type];
		unset($this->boundValues[$param]);
		return true;
	}

	public function execute(?array $params = null): bool
	{
		$parameters = [];
		if ($params !== null) {
			foreach ($params as $name => $value) {
				$parameters[] = [
					'name' => is_int($name) ? $name + 1 : $name,
					'value' => $value,
					'type' => $value === null ? \PDO::PARAM_NULL : (is_int($value) ? \PDO::PARAM_INT : (is_bool($value) ? \PDO::PARAM_BOOL : \PDO::PARAM_STR)),
				];
			}
		}
		foreach ($this->boundReferences as $name => $binding) {
			$parameters[] = ['name' => $name, 'value' => $binding['ref'], 'type' => $binding['type']];
		}
		foreach ($this->boundValues as $name => $binding) {
			$parameters[] = ['name' => $name, 'value' => $binding['value'], 'type' => $binding['type']];
		}
		$response = $this->pdo->executeStatement($this->queryString, $parameters);
		if ($response === false) {
			$this->lastError = $this->pdo->errorInfo();
			return false;
		}
		$this->lastError = $response['errorInfo'] ?? ['00000', null, null];
		$this->columns = $response['columns'] ?? [];
		$this->rows = $response['rows'] ?? [];
		$this->num_rows = count($this->rows);
		$this->rowCountValue = (int) ($response['rowCount'] ?? 0);
		$this->cursor = 0;
		return true;
	}

	public function fetch(int $mode = \PDO::FETCH_DEFAULT, int $cursorOrientation = \PDO::FETCH_ORI_NEXT, int $cursorOffset = 0)
	{
		if ($this->cursor >= count($this->rows)) {
			return false;
		}
		$mode = $mode === \PDO::FETCH_DEFAULT ? $this->fetchMode : $mode;
		$row = $this->rows[$this->cursor++];
		$assoc = [];
		foreach ($this->columns as $index => $column) {
			$assoc[$column['name'] ?? (string) $index] = $row[$index] ?? null;
		}
		if ($mode === \PDO::FETCH_NUM) {
			return array_values($row);
		}
		if ($mode === \PDO::FETCH_BOTH) {
			return array_merge(array_values($row), $assoc);
		}
		if ($mode === \PDO::FETCH_OBJ) {
			return (object) $assoc;
		}
		return $assoc;
	}

	public function fetchAll(int $mode = \PDO::FETCH_DEFAULT, ...$args): array
	{
		$result = [];
		while (($row = $this->fetch($mode)) !== false) {
			$result[] = $row;
		}
		return $result;
	}

	public function fetchColumn(int $column = 0)
	{
		$row = $this->fetch(\PDO::FETCH_NUM);
		return is_array($row) ? ($row[$column] ?? false) : false;
	}

	public function rowCount(): int
	{
		return $this->rowCountValue;
	}

	public function columnCount(): int
	{
		return count($this->columns);
	}

	public function getColumnMeta(int $column)
	{
		return $this->columns[$column] ?? false;
	}

	public function setFetchMode(int $mode, ...$args): bool
	{
		$this->fetchMode = $mode;
		return true;
	}

	public function closeCursor(): bool
	{
		$this->cursor = count($this->rows);
		return true;
	}

	public function errorCode(): ?string
	{
		return $this->lastError[0];
	}

	public function errorInfo(): array
	{
		return $this->lastError;
	}

	public function fetch_assoc()
	{
		return $this->fetch(\PDO::FETCH_ASSOC);
	}

	public function fetch_row()
	{
		return $this->fetch(\PDO::FETCH_NUM);
	}

	public function fetch_field(): \stdClass
	{
		return (object) ($this->getColumnMeta($this->_offset++) ?: []);
	}
}

if (class_exists('\PDOFactory')) {
	\PDOFactory::registerDriver('mysql+https', new RemoteMySqlHttpsDriver());
}
