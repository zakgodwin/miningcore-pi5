using Miningcore.Blockchain.Equihash.DaemonResponses;
using Miningcore.Extensions;
using NBitcoin;
using NLog;

namespace Miningcore.Blockchain.Equihash.Custom.Kerrigan;

/// <summary>
/// Kerrigan equihash job. Uses daemon-built coinbasetxn.
/// </summary>
public class KerriganJob : EquihashJob
{
    private static readonly ILogger logger = LogManager.GetCurrentClassLogger();

    protected override void BuildCoinbase()
    {
        var equihashTemplate = BlockTemplate as EquihashBlockTemplate;

        if(equihashTemplate?.CoinbaseTx?.Data != null)
        {
            coinbaseInitial = equihashTemplate.CoinbaseTx.Data.HexToByteArray();
            coinbaseInitialHash = new byte[32];
            sha256D.Digest(coinbaseInitial, coinbaseInitialHash);

            blockReward = BlockTemplate.CoinbaseValue;
            rewardToPool = new Money(BlockTemplate.CoinbaseValue, MoneyUnit.Satoshi);

            logger.Info(() => $"Using daemon coinbasetxn at height {BlockTemplate.Height} ({coinbaseInitial.Length} bytes)");
        }
        else
        {
            logger.Warn(() => $"No coinbasetxn from daemon at height {BlockTemplate.Height} — fallback");
            base.BuildCoinbase();
        }
    }

    protected override byte[] SerializeBlock(Span<byte> header, Span<byte> coinbase, Span<byte> solution)
    {
        var transactionCount = (uint) BlockTemplate.Transactions.Length + 1;
        var rawTransactionBuffer = BuildRawTransactionBuffer();

        using(var stream = new MemoryStream())
        {
            var bs = new BitcoinStream(stream, true);

            stream.Write(header);

            var solutionArr = solution.ToArray();
            bs.ReadWriteAsVarString(ref solutionArr);

            bs.ReadWriteAsVarInt(ref transactionCount);

            var coinbaseArr = coinbase.ToArray();
            bs.ReadWriteAsVarString(ref coinbaseArr);

            stream.Write(rawTransactionBuffer);

            return stream.ToArray();
        }
    }
}
