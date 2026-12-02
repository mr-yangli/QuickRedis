using System.Globalization;
using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;

namespace QuickRedis.Tests;

/// <summary>
/// 文档口径防漂移：README / 使用文档 / 本版变更说明里的测试数量必须等于代码里的真实发现数。
/// 这些数字曾在六处互相矛盾（314 / 322 / 346 并存），纯靠人工同步不住，故用一条用例钉住。
/// 只校验 CHANGELOG 的当前版本段落：旧版本条目是当时的历史快照，不参与对账。
/// </summary>
public class DocConsistencyTests
{
    private static readonly string[] TestAttributes = ["Xunit.FactAttribute", "Xunit.TheoryAttribute"];

    private static readonly Regex UsageCounts = new(@"共 (\d+) 个测试方法（xunit\.v3，双 TFM 跑满 (\d+) 例）", RegexOptions.Compiled);
    private static readonly Regex BookCount = new(@"分 (\d+) 册", RegexOptions.Compiled);
    private static readonly Regex ReadmeRun = new(@"本机 (\d+) 例：(\d+) 通过 / (\d+) 跳过", RegexOptions.Compiled);
    private static readonly Regex ChangelogCounts = new(@"加上既有各册共 (\d+) 例.*?本机 (\d+) 过 / (\d+) 跳，7\.4\.9 全 (\d+) 过", RegexOptions.Compiled | RegexOptions.Singleline);
    private static readonly Regex PropsVersion = new(@"<Version>([0-9][0-9A-Za-z.\-]*)</Version>", RegexOptions.Compiled);
    private static readonly Regex ChangelogTop = new(@"^##\s+([0-9][0-9A-Za-z.\-]*)", RegexOptions.Compiled | RegexOptions.Multiline);
    private static readonly Regex ReleaseNotes = new(@"<PackageReleaseNotes>(.*?)</PackageReleaseNotes>", RegexOptions.Compiled | RegexOptions.Singleline);

    /// <summary>
    /// 发布元数据一致性：props 的 Version、CHANGELOG 顶部小节、包内发布说明三处必须指向同一版本。
    /// 10.4.0 发布后复查发现包根本没有 Release Notes 栏——缺的就是这道闸。
    /// </summary>
    [Fact]
    public void package_metadata_matches_changelog()
    {
        string root = FindRepoRoot();
        string props = ReadDoc(root, "Directory.Build.props");
        string changelog = ReadDoc(root, "CHANGELOG.md");

        string current = Single(PropsVersion, props, "Directory.Build.props", "<Version>x.y.z</Version>").Groups[1].Value;

        // 顶部小节 = 第一个 ## 版本头（历史版本头有 10 来个，不能按唯一性要求）；
        // 但要保证同一版本不会在两个小节里出现（复制粘贴 CHANGELOG 的典型后果）。
        MatchCollection sections = ChangelogTop.Matches(changelog);
        Assert.True(sections.Count > 0, "CHANGELOG 没有任何版本小节");
        Assert.Equal(current, sections[0].Groups[1].Value);
        Assert.Equal(1, sections.Cast<Match>().Count(m => m.Groups[1].Value == current));

        string text = Single(ReleaseNotes, props, "Directory.Build.props", "<PackageReleaseNotes>").Groups[1].Value.Trim();
        Assert.True(text.Length >= 80, $"包内发布说明过短（{text.Length} 字），等于没写");
        Assert.Contains(current, text, StringComparison.Ordinal);
        Assert.Contains("CHANGELOG.md", text, StringComparison.Ordinal);
    }

    /// <summary>
    /// 哨兵故障切换演练册要关停节点，只在 run-sentinel-tests.ps1 -Drill 的一次性靶上运行；
    /// 常规靶（本机 / 7.4.9）必然跳过它，文档口径要按这个规则对账。
    /// </summary>
    private static int DrillOnlyMethods() =>
        typeof(SentinelFailoverTests).Assembly.GetTypes()
            .Where(type => type == typeof(SentinelFailoverTests))
            .Sum(type => TestMethods(type).Count());

    [Fact]
    public void documented_test_counts_match_discovery()
    {
        string root = FindRepoRoot();
        int methods = CountTestMethods();
        int books = CountTestBooks();
        // 命令册没有数据行 Theory，故每个方法在两个 TFM 上各执行一次
        int executed = methods * 2;

        string readme = ReadDoc(root, "README.md");
        string usage = ReadDoc(root, "docs/quickredis-usage.md");
        // 数量口径扫全文（而不是只看顶部小节）：版本 bump 后顶部小节会变成"本补丁版"，
        // 只查顶部就会漏掉真正的数字段；Single() 同时保证全文只有一处该口径句。
        string changelog = ReadDoc(root, "CHANGELOG.md");

        Match usageMatch = Single(UsageCounts, usage, "使用文档", "共 N 个测试方法（xunit.v3，双 TFM 跑满 N 例）");
        Assert.Equal(methods, int.Parse(usageMatch.Groups[1].Value, CultureInfo.InvariantCulture));
        Assert.Equal(executed, int.Parse(usageMatch.Groups[2].Value, CultureInfo.InvariantCulture));

        Match readmeMatch = Single(ReadmeRun, readme, "README", "本机 N 例：N 通过 / N 跳过");
        Assert.Equal(executed, int.Parse(readmeMatch.Groups[1].Value, CultureInfo.InvariantCulture));
        int passed = int.Parse(readmeMatch.Groups[2].Value, CultureInfo.InvariantCulture);
        int skipped = int.Parse(readmeMatch.Groups[3].Value, CultureInfo.InvariantCulture);
        Assert.Equal(executed, passed + skipped);

        // 册数：README 与使用文档同口径，且等于真实测试类数
        foreach (var (name, text) in new[] { ("README", readme), ("使用文档", usage) })
        {
            Match match = Single(BookCount, text, name, "分 N 册");
            Assert.Equal(books, int.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture));
        }

        Match logMatch = Single(ChangelogCounts, changelog, "本版变更说明", "测试数量口径句");
        Assert.Equal(executed, int.Parse(logMatch.Groups[1].Value, CultureInfo.InvariantCulture));
        Assert.Equal(passed, int.Parse(logMatch.Groups[2].Value, CultureInfo.InvariantCulture));
        Assert.Equal(skipped, int.Parse(logMatch.Groups[3].Value, CultureInfo.InvariantCulture));
        // 7.4.9 靶无版本门控，故"全 N 过"= 方法数减去只在 -Drill 一次性靶上运行的演练册
        Assert.Equal(methods - DrillOnlyMethods(), int.Parse(logMatch.Groups[4].Value, CultureInfo.InvariantCulture));
    }

    /// <summary>
    /// 取唯一匹配：出现两次以上就失败。防漂移门禁只查第一处的话，
    /// 文档里另留一处旧数字（本轮之前的毛病）照样能过。
    /// </summary>
    private static Match Single(Regex regex, string text, string doc, string what)
    {
        MatchCollection all = regex.Matches(text);
        Assert.True(all.Count == 1, $"{doc} 里「{what}」应恰好出现一次，实际 {all.Count} 次（多处数字必然互相矛盾）");
        return all[0];
    }

    private static readonly Regex Construction = new(
        @"QuickRedisClient\.\w+\(|RedisOptions\.\w+\(|Sentinels\s*=\s*\[|Primary\s*=\s*RedisEndPoint\.Parse\(",
        RegexOptions.Compiled);
    private static readonly Regex LiteralAddress = new("\"(127\\.0\\.0\\.1|localhost|\\[?::1\\]?)[:,]", RegexOptions.Compiled);

    [Fact]
    public void literal_test_targets_are_declared_target_agnostic()
    {
        // 用例里写死地址会让版本门控与被测服务器脱钩：QUICKREDIS_TEST_CONNECTION 指到别处时，
        // 跳过判断打靶服务器、命令实际打本机。靶基座自身例外；
        // 真正与靶无关的用例（构造期即抛、不发任何请求）必须就地标注「靶无关」声明意图。
        string dir = Path.Combine(FindRepoRoot(), "tests", "QuickRedis.Tests");
        string[] helpers = ["RedisTestServer.cs", "RedisClusterServer.cs", "RedisSentinelServer.cs"];
        var offenders = new List<string>();
        foreach (string file in Directory.GetFiles(dir, "*.cs"))
        {
            if (helpers.Contains(Path.GetFileName(file), StringComparer.OrdinalIgnoreCase))
            {
                continue;
            }

            string[] lines = File.ReadAllLines(file, Encoding.UTF8);
            for (int i = 0; i < lines.Length; i++)
            {
                if (!Construction.IsMatch(lines[i]) || !LiteralAddress.IsMatch(lines[i]))
                {
                    continue;
                }

                bool declared = lines[i].Contains("靶无关", StringComparison.Ordinal)
                    || (i > 0 && lines[i - 1].Contains("靶无关", StringComparison.Ordinal));
                if (!declared)
                {
                    offenders.Add($"{Path.GetFileName(file)}:{i + 1}: {lines[i].Trim()}");
                }
            }
        }

        Assert.Empty(offenders);
    }

    private static int CountTestMethods() => TestClasses().Sum(type => TestMethods(type).Count());

    private static int CountTestBooks() => TestClasses().Count();

    private static IEnumerable<Type> TestClasses() =>
        typeof(DocConsistencyTests).Assembly.GetTypes()
            .Where(type => type.IsClass && !type.IsAbstract && TestMethods(type).Any());

    private static IEnumerable<MethodInfo> TestMethods(Type type) =>
        type.GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
            .Where(method => method.CustomAttributes.Any(attr => TestAttributes.Contains(attr.AttributeType.FullName)));

    private static string FindRepoRoot()
    {
        DirectoryInfo? dir = new(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "QuickRedis.slnx")))
        {
            dir = dir.Parent;
        }

        if (dir is null)
        {
            Assert.Skip("未找到仓库根（QuickRedis.slnx），文档口径校验跳过");
        }

        return dir!.FullName;
    }

    private static string ReadDoc(string root, string relative)
    {
        string path = Path.Combine(root, relative.Replace('/', Path.DirectorySeparatorChar));
        Assert.True(File.Exists(path), $"文档不存在：{relative}");
        return File.ReadAllText(path, Encoding.UTF8);
    }
}
