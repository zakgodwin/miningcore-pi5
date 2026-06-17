using Autofac;
using Miningcore.Blockchain.Bitcoin;
using Miningcore.Blockchain.Bitcoin.Configuration;
using Miningcore.Blockchain.Bitcoin.DaemonResponses;
using Miningcore.Blockchain.Progpow.Custom.Firo;
using Miningcore.Blockchain.Progpow.Custom.Kerrigan;
using Miningcore.Configuration;
using Miningcore.Contracts;
using Miningcore.Crypto;
using Miningcore.Extensions;
using Miningcore.JsonRpc;
using Miningcore.Messaging;
using Miningcore.Rpc;
using Miningcore.Stratum;
using Miningcore.Time;
using Newtonsoft.Json;
using NLog;

namespace Miningcore.Blockchain.Progpow;

public class ProgpowJobManager : BitcoinJobManagerBase<ProgpowJob>
{
    public ProgpowJobManager(
        IComponentContext ctx,
        IMasterClock clock,
        IMessageBus messageBus,
        IExtraNonceProvider extraNonceProvider) :
        base(ctx, clock, messageBus, extraNonceProvider)
    {
    }

    private ProgpowCoinTemplate coin;

    private async Task<RpcResponse<BlockTemplate>> GetBlockTemplateAsync(CancellationToken ct)
    {
        // Try GBTArgs from extraPoolConfig, then from raw Extra dict, then default
        var gbtArgs = extraPoolConfig?.GBTArgs;

        if(gbtArgs == null && poolConfig.Extra?.ContainsKey("GBTArgs") == true)
            gbtArgs = Newtonsoft.Json.Linq.JToken.FromObject(poolConfig.Extra["GBTArgs"]);

        // GBTArgs must be wrapped in array for positional params: "params": [{..}]
        var gbtParams = gbtArgs != null ? new object[] { gbtArgs } : GetBlockTemplateParams();

        var result = await rpc.ExecuteAsync<BlockTemplate>(logger,
            BitcoinCommands.GetBlockTemplate, ct, gbtParams);

        return result;
    }

    private RpcResponse<BlockTemplate> GetBlockTemplateFromJson(string json)
    {
        var result = JsonConvert.DeserializeObject<JsonRpcResponse>(json);
        return new RpcResponse<BlockTemplate>(result!.ResultAs<BlockTemplate>());
    }

    private ProgpowJob CreateJob()
    {
        switch(coin.Symbol)
        {
            case "FIRO":
                return new FiroJob();
            case "KRGN":
                return new KerriganProgpowJob();
        }

        return new ProgpowJob();
    }

    private double ShareMultiplier => coin.ShareMultiplier;

    protected override void PostChainIdentifyConfigure()
    {
        base.PostChainIdentifyConfigure();

        if(poolConfig.EnableInternalStratum == false || coin.HeaderHasherValue is not IHashAlgorithmInit hashInit)
            return;

        if(!hashInit.DigestInit(poolConfig))
            logger.Error(() => $"{hashInit.GetType().Name} initialization failed");
    }

    protected override async Task PostStartInitAsync(CancellationToken ct)
    {
        if(poolConfig.EnableInternalStratum == true)
        {
            // make sure we have a current light cache
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(5));

            do
            {
                var response = await GetBlockTemplateAsync(ct);
                var blockTemplate = response?.Response;

                if(blockTemplate != null)
                {
                    logger.Info(() => "Loading current light cache ..");

                    int? daemonEpoch = null;
                    if(blockTemplate.Extra?.TryGetValue("pprpcepoch", out var epochObj) == true && epochObj != null)
                    {
                        daemonEpoch = Convert.ToInt32(epochObj);
                        logger.Info(() => $"Daemon provided epoch {daemonEpoch} for block {blockTemplate.Height}");
                    }

                    await coin.ProgpowHasher.GetCacheAsync(logger, (int) blockTemplate.Height, ct);

                    logger.Info(() => "Loaded current light cache");
                    break;
                }

                logger.Info(() => "Waiting for first valid block template");
            } while(await timer.WaitForNextTickAsync(ct));
        }

        await base.PostStartInitAsync(ct);
    }

    protected override async Task<(bool IsNew, bool Force)> UpdateJob(CancellationToken ct, bool forceUpdate, string via = null, string json = null)
    {
        try
        {
            if(forceUpdate)
                lastJobRebroadcast = clock.Now;

            var response = string.IsNullOrEmpty(json)
                ? await GetBlockTemplateAsync(ct)
                : GetBlockTemplateFromJson(json);

            if(response == null || response.Error != null)
            {
                logger.Warn(() => $"Unable to update job. Daemon responded with: {response?.Error?.Message} Code {response?.Error?.Code}");
                return (false, forceUpdate);
            }

            var blockTemplate = response.Response;
            var job = currentJob;

            if(blockTemplate == null)
            {
                logger.Warn(() => "Unable to update job. Daemon returned null block template.");
                return (false, forceUpdate);
            }

            var isNew = job == null ||
                (job.BlockTemplate?.PreviousBlockhash != blockTemplate.PreviousBlockhash ||
                 blockTemplate.Height > job.BlockTemplate?.Height);

            if(isNew)
                messageBus.NotifyChainHeight(poolConfig.Id, blockTemplate.Height, poolConfig.Template);

            if(isNew || forceUpdate)
            {
                job = CreateJob();
                var blockHeight = blockTemplate.Height;

                int? daemonEpoch = null;
                if(blockTemplate.Extra?.TryGetValue("pprpcepoch", out var epochObj) == true && epochObj != null)
                {
                    daemonEpoch = Convert.ToInt32(epochObj);
                    logger.Info(() => $"Using daemon-provided epoch {daemonEpoch} for block {blockHeight}");
                }

                var progpowHasher = await coin.ProgpowHasher.GetCacheAsync(logger, (int) blockTemplate.Height, ct);

                job.Init(blockTemplate, NextJobId(),
                    poolConfig, extraPoolConfig, clusterConfig, clock, poolAddressDestination, network, isPoS,
                    ShareMultiplier, coin.CoinbaseHasherValue, coin.HeaderHasherValue, coin.BlockHasherValue, progpowHasher);

                if(isNew)
                {
                    if(via != null)
                        logger.Info(() => $"Detected new block {blockTemplate.Height} [{via}]");
                    else
                        logger.Info(() => $"Detected new block {blockTemplate.Height}");

                    BlockchainStats.LastNetworkBlockTime = clock.Now;
                    BlockchainStats.BlockHeight = blockTemplate.Height;
                    BlockchainStats.NetworkDifficulty = job.Difficulty;
                    BlockchainStats.NextNetworkTarget = blockTemplate.Target;
                    BlockchainStats.NextNetworkBits = blockTemplate.Bits;
                }
                else
                {
                    if(via != null)
                        logger.Debug(() => $"Template update {blockTemplate.Height} [{via}]");
                    else
                        logger.Debug(() => $"Template update {blockTemplate.Height}");
                }

                currentJob = job;
            }

            return (isNew, forceUpdate);
        }
        catch(OperationCanceledException)
        {
            // ignored
        }
        catch(Exception ex)
        {
            logger.Error(ex, () => $"Error during {nameof(UpdateJob)}");
        }

        return (false, forceUpdate);
    }

    protected override object GetJobParamsForStratum(bool isNew)
    {
        var job = currentJob;
        return job?.GetJobParams(isNew);
    }

    #region API-Surface

    public override void Configure(PoolConfig pc, ClusterConfig cc)
    {
        coin = pc.Template.As<ProgpowCoinTemplate>();
        extraPoolConfig = pc.Extra.SafeExtensionDataAs<BitcoinPoolConfigExtra>();
        extraPoolPaymentProcessingConfig = pc.PaymentProcessing?.Extra?.SafeExtensionDataAs<BitcoinPoolPaymentProcessingConfigExtra>();

        if(extraPoolConfig?.MaxActiveJobs.HasValue == true)
            maxActiveJobs = extraPoolConfig.MaxActiveJobs.Value;

        hasLegacyDaemon = extraPoolConfig?.HasLegacyDaemon == true;

        if(pc.EnableInternalStratum == true)
            coin.ProgpowHasher.Setup(3);

        base.Configure(pc, cc);
    }

    public object[] GetSubscriberData(StratumConnection worker)
    {
        Contract.RequiresNonNull(worker);

        var context = worker.ContextAs<ProgpowWorkerContext>();
        context.ExtraNonce1 = extraNonceProvider.Next();

        return new object[]
        {
            context.ExtraNonce1,
        };
    }

    public void PrepareWorkerJob(ProgpowWorkerJob workerJob, out string headerHash)
    {
        headerHash = null;

        var job = currentJob;

        if(job != null)
        {
            lock(job)
            {
                job.PrepareWorkerJob(workerJob, out headerHash);
            }
        }
    }

    public async ValueTask<Share> SubmitShareAsync(StratumConnection worker, object submission,
        CancellationToken ct)
    {
        Contract.RequiresNonNull(worker);
        Contract.RequiresNonNull(submission);

        if(submission is not object[] submitParams)
            throw new StratumException(StratumError.Other, "invalid params");

        var context = worker.ContextAs<ProgpowWorkerContext>();

        var workerValue = (submitParams[0] as string)?.Trim();
        var jobId = submitParams[1] as string;
        var nonce = (submitParams[2] as string)?.Substring(2);
        var headerHash = (submitParams[3] as string)?.Substring(2);
        var mixHash = (submitParams[4] as string)?.Substring(2);

        if(string.IsNullOrEmpty(workerValue))
            throw new StratumException(StratumError.Other, "missing or invalid workername");

        ProgpowWorkerJob job;
        lock(context)
        {
            if((job = context.FindJob(jobId)) == null)
                throw new StratumException(StratumError.MinusOne, "invalid jobid");
        }

        if(job == null)
            throw new StratumException(StratumError.JobNotFound, "job not found");

        var (share, blockHex) = job.ProcessShare(logger, worker, nonce, headerHash, mixHash);

        share.PoolId = poolConfig.Id;
        share.IpAddress = worker.RemoteEndpoint.Address.ToString();
        share.Miner = context.Miner;
        share.Worker = context.Worker;
        share.UserAgent = context.UserAgent;
        share.Source = clusterConfig.ClusterName;
        share.Created = clock.Now;

        if(share.IsBlockCandidate)
        {
            logger.Info(() => $"Submitting block {share.BlockHeight} [{share.BlockHash}]");

            var acceptResponse = await SubmitBlockAsync(share, blockHex, ct);
            share.IsBlockCandidate = acceptResponse.Accepted;

            if(share.IsBlockCandidate)
            {
                logger.Info(() => $"Daemon accepted block {share.BlockHeight} [{share.BlockHash}] submitted by {context.Miner}");
                OnBlockFound();
                share.TransactionConfirmationData = acceptResponse.CoinbaseTx;
            }
            else
            {
                share.TransactionConfirmationData = null;
            }
        }

        return share;
    }

    #endregion // API-Surface
}
