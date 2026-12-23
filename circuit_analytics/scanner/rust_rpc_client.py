from chia.types.coin_spend import CoinSpend
import aiohttp
import asyncio


class AttrDict(dict):
    """Dictionary supporting both key and attribute access."""

    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError as e:
            raise AttributeError(name) from e

    def __setattr__(self, name, value):
        self[name] = value


def to_attrdict(data):
    """Recursively convert JSON dictionaries to AttrDict objects."""

    if isinstance(data, dict):
        return AttrDict({
            key: to_attrdict(value)
            for key, value in data.items()
        })

    if isinstance(data, list):
        return [to_attrdict(item) for item in data]

    return data


class RustRpcClient:
    def __init__(self, url: str):
        self.url = url.rstrip("/")
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=600)
        )

    async def _post(self, endpoint: str, json_data=None, retries=3):
        for attempt in range(retries + 1):
            try:
                async with self.session.post(
                    f"{self.url}/{endpoint}",
                    json=json_data,
                ) as response:

                    if response.status in (429, 502, 503, 504):
                        body = await response.text()

                        if attempt == retries:
                            raise RuntimeError(
                                f"Rust RPC {endpoint} failed after "
                                f"{retries + 1} attempts. "
                                f"HTTP {response.status}: {body}"
                            )

                        delay = 2 ** attempt

                        print(
                            f"Rust RPC {endpoint} returned "
                            f"HTTP {response.status}: {body}. "
                            f"Retrying in {delay}s "
                            f"(attempt {attempt + 1}/{retries + 1})"
                        )

                        await asyncio.sleep(delay)
                        continue

                    response.raise_for_status()
                    return await response.json()

            except (
                aiohttp.ClientConnectionError,
                asyncio.TimeoutError,
            ) as e:

                if attempt == retries:
                    raise

                delay = 2 ** attempt

                print(
                    f"Rust RPC {endpoint} failed: {e}. "
                    f"Retrying in {delay}s "
                    f"(attempt {attempt + 1}/{retries + 1})"
                )

                await asyncio.sleep(delay)

    async def _get(self, endpoint: str, params=None, retries=3):
        for attempt in range(retries + 1):
            try:
                async with self.session.get(
                    f"{self.url}/{endpoint}",
                    params=params,
                ) as response:

                    # Retry temporary server errors and rate limits.
                    if response.status in (429, 502, 503, 504):
                        body = await response.text()

                        if attempt == retries:
                            raise RuntimeError(
                                f"Rust RPC {endpoint} failed after "
                                f"{retries + 1} attempts. "
                                f"HTTP {response.status}: {body}"
                            )

                        delay = 2 ** attempt

                        print(
                            f"Rust RPC {endpoint} returned "
                            f"HTTP {response.status}: {body}. "
                            f"Retrying in {delay}s "
                            f"(attempt {attempt + 1}/{retries + 1})"
                        )

                        await asyncio.sleep(delay)
                        continue

                    response.raise_for_status()
                    return await response.json()

            except (
                aiohttp.ClientConnectionError,
                asyncio.TimeoutError,
            ) as e:

                if attempt == retries:
                    raise

                delay = 2 ** attempt

                print(
                    f"Rust RPC {endpoint} failed: {e}. "
                    f"Retrying in {delay}s "
                    f"(attempt {attempt + 1}/{retries + 1})"
                )

                await asyncio.sleep(delay)

    async def get_blockchain_state(self):
        data = await self._get("get_blockchain_state")
        return to_attrdict(data)

    async def get_block_records(self, start_height, end_height):
        data = await self._get(
            "get_block_records",
            {
                "start_height": start_height,
                "end_height": end_height,
            },
        )
        return to_attrdict(data)

    async def get_block_spends(self, header_hash: str):
        data = await self._get(
            "get_block_spends",
            {"header_hash": str(header_hash)},
        )

        return [
            CoinSpend.from_bytes(bytes.fromhex(spend))
            for spend in data["coin_spends"]
        ]

    async def get_block_timestamp(self, height):
        blocks = await self.get_block_records(height, height + 1)

        block = next(
            (b for b in blocks if b.height == height),
            None
        )

        if block is None:
            raise RuntimeError(f"Block {height} not found in RPC response")

        return block.timestamp


    async def get_coin_records_by_names(self, coin_names,getTM=False):
        # Normalize coin IDs.
        if isinstance(coin_names, (bytes, str)):
            coin_names = [coin_names]

        # Normalize coin IDs.
        coin_names = [
            coin_name.hex() if isinstance(coin_name, bytes) else str(coin_name)
            for coin_name in coin_names
        ]

        data = await self._post(
            "get_coin_record_by_names",
            {"names": coin_names},
        )

        records = to_attrdict(data)
        
        # Retrieve creation timestamps.
        if getTM:
            for record in records:
                record.timestamp = await self.get_block_timestamp(
                    record.confirmed_block_index
                )
            

        return records


    async def get_coin_spend(self, coin_id: str, height: int):
        if isinstance(coin_id, bytes):
            coin_id = coin_id.hex()

        data = await self._get(
            "get_coin_spend",
            {
                "name": str(coin_id),
                "height": height,
            },
        )

        response = CoinSpend.from_bytes(bytes.fromhex(data["coin_spend"]))
        
        return response


    async def get_coin_spends(self, coin_ids, height):
        return await asyncio.gather(
            *(
                self.get_coin_spend(coin_id, height)
                for coin_id in coin_ids
            )
        )


    async def close(self):
        await self.session.close()

