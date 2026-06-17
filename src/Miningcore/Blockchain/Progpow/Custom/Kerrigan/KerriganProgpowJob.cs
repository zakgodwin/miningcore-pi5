using Miningcore.Blockchain.Bitcoin;
using Miningcore.Blockchain.Bitcoin.DaemonResponses;
using Miningcore.Extensions;
using NBitcoin;
using NBitcoin.DataEncoders;
using Newtonsoft.Json.Linq;
using NLog;
using Transaction = NBitcoin.Transaction;

namespace Miningcore.Blockchain.Progpow.Custom.Kerrigan;

/// <summary>
/// Kerrigan KawPoW job. Uses daemon-built coinbasetxn and Kerrigan-specific block serialization.
/// </summary>
public class KerriganProgpowJob : ProgpowJob
{
    private static readonly ILogger logger = LogManager.GetCurrentClassLogger();
    private bool useDaemonCoinbase;

    protected override void BuildCoinbase()
    {
        string coinbasetxnHex = null;

        if(BlockTemplate.Extra != null)
        {
            coinbasetxnHex = BlockTemplate.Extra.SafeExtensionDataAs<string>("coinbasetxn", "data");

            if(string.IsNullOrEmpty(coinbasetxnHex) && BlockTemplate.Extra.ContainsKey("coinbasetxn"))
            {
                var cbtxn = BlockTemplate.Extra["coinbasetxn"];
                var preview = cbtxn?.ToString();
                var previewText = string.IsNullOrEmpty(preview)
                    ? preview
                    : preview.Substring(0, Math.Min(100, preview.Length));

                logger.Info(() => $"coinbasetxn type: {cbtxn?.GetType().Name}, value preview: {previewText}");

                if(cbtxn is JObject jo)
                    coinbasetxnHex = jo["data"]?.ToString();
                else if(cbtxn is IDictionary<string, object> dict && dict.ContainsKey("data"))
                    coinbasetxnHex = dict["data"]?.ToString();
            }
        }

        if(!string.IsNullOrEmpty(coinbasetxnHex))
        {
            coinbaseInitial = coinbasetxnHex.HexToByteArray();
            coinbaseFinal = Array.Empty<byte>();
            useDaemonCoinbase = true;

            var minerReward = BlockTemplate.Extra?.SafeExtensionDataAs<long>("coinbasevalue_miner") ?? 0;
            rewardToPool = new Money(minerReward > 0 ? minerReward : BlockTemplate.CoinbaseValue, MoneyUnit.Satoshi);

            logger.Info(() => $"Using daemon coinbasetxn at height {BlockTemplate.Height} ({coinbaseInitial.Length} bytes)");
        }
        else
        {
            var extraKeys = BlockTemplate.Extra != null ? string.Join(", ", BlockTemplate.Extra.Keys) : "null";
            logger.Warn(() => $"No coinbasetxn from daemon at height {BlockTemplate.Height} (Extra keys: {extraKeys}) — falling back to constructed coinbase");
            base.BuildCoinbase();
        }
    }

    protected override byte[] SerializeCoinbase(string extraNonce1)
    {
        if(useDaemonCoinbase)
            return coinbaseInitial;

        return base.SerializeCoinbase(extraNonce1);
    }

    protected override byte[] SerializeHeader(Span<byte> coinbaseHash)
    {
        var merkleRoot = mt.WithFirst(coinbaseHash.ToArray());
        var version = BlockTemplate.Version;

#pragma warning disable 618
        var blockHeader = new BlockHeader
#pragma warning restore 618
        {
            Version = unchecked((int) version),
            Bits = new Target(Encoders.Hex.DecodeData(BlockTemplate.Bits)),
            HashPrevBlock = uint256.Parse(BlockTemplate.PreviousBlockhash),
            HashMerkleRoot = new uint256(merkleRoot),
            BlockTime = DateTimeOffset.FromUnixTimeSeconds(BlockTemplate.CurTime),
            Nonce = 0
        };

        return blockHeader.ToBytes();
    }

    protected override byte[] SerializeBlock(byte[] header, byte[] coinbase, ulong nonce, byte[] mixHash)
    {
        var rawTransactionBuffer = BuildRawTransactionBuffer();
        var transactionCount = (uint) BlockTemplate.Transactions.Length + 1;

        using var stream = new MemoryStream();

        stream.Write(header, 0, header.Length);

        var nHeightBytes = BitConverter.GetBytes((uint) BlockTemplate.Height);
        stream.Write(nHeightBytes, 0, 4);

        var nonceBytes = BitConverter.GetBytes(nonce);
        stream.Write(nonceBytes, 0, 8);

        stream.Write(mixHash, 0, mixHash.Length);

        WriteCompactSize(stream, transactionCount);
        stream.Write(coinbase, 0, coinbase.Length);
        stream.Write(rawTransactionBuffer, 0, rawTransactionBuffer.Length);

        return stream.ToArray();
    }

    private static void WriteCompactSize(Stream stream, uint value)
    {
        if(value < 0xFD)
            stream.WriteByte((byte) value);
        else if(value <= 0xFFFF)
        {
            stream.WriteByte(0xFD);
            stream.Write(BitConverter.GetBytes((ushort) value), 0, 2);
        }
        else
        {
            stream.WriteByte(0xFE);
            stream.Write(BitConverter.GetBytes(value), 0, 4);
        }
    }
}
