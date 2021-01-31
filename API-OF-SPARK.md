<div align="center" > <h1> BỘ BA API CỦA APACHE SPARK: DataFrame, DataSet, RDD </h1></div>

## 1. TỔNG QUÁT
<p align="justify"> &nbsp;&nbsp;&nbsp;&nbsp; Khi làm việc Apache Spark, chúng ta thường gặp bộ ba API: DataFrame, DataSet và RDD. Đây là một trong những điểm hấp dẫn của Apache Spark đối với các nhà phát triển với các API dễ sử dụng, để hoạt động trên các tập dữ liệu lớn, trên các ngôn ngữ: Scala, Java, Python và R. Vì sao lại có sự xuất hiện của bộ ba API này? Tại sao, khi nào nên sử dụng từng bộ? Và cách sử dụng chúng như thế nào, chúng ta sẽ tìm hiểu trong bài viết sau đây?

### 1.1 RDD - CỐT LÕI CỦA APACHE SPARK

<p align="justify"> &nbsp;&nbsp;&nbsp;&nbsp; RDD ( Resilient Distributed Datasets) - tập dữ liệu phân tán có khả năng phục hồi là một cấu trúc dữ liệu cơ bản của Spark. Nó là một tập hợp các đối tượng được phân phối bất biến. Mỗi tập dữ liệu trong RDD được chia thành các phân vùng logic, có thể được tính toán trên các nút khác nhau của cụm. RDD có thể chứa các đối tượng Python, Java hoặc Scala bất kỳ, bao gồm các lớp do người dùng định nghĩa.</p>

<p align="justify"> &nbsp;&nbsp;&nbsp;&nbsp;Apache Về mặt hình thức, RDD là một tập hợp các bản ghi được phân vùng, chỉ đọc. RDD có thể được tạo thông qua các hoạt động xác định trên dữ liệu trên bộ lưu trữ ổn định hoặc các RDD khác. RDD là một tập hợp các phần tử chịu được lỗi có thể hoạt động song song.</p>

<p align="justify"> &nbsp;&nbsp;&nbsp;&nbsp;Apache Có hai cách để tạo RDD - song song một tập hợp hiện có trong chương trình trình điều khiển của bạn hoặc tham chiếu tập dữ liệu trong hệ thống lưu trữ bên ngoài, chẳng hạn như hệ thống tệp chia sẻ, HDFS, HBase hoặc bất kỳ nguồn dữ liệu nào cung cấp Định dạng đầu vào Hadoop.</p>

<p align="justify"> &nbsp;&nbsp;&nbsp;&nbsp;Spark sử dụng khái niệm RDD để đạt được các hoạt động MapReduce nhanh hơn và hiệu quả hơn. Trước tiên, chúng ta hãy thảo luận về cách các hoạt động MapReduce diễn ra và tại sao chúng không hiệu quả như vậy.</p>

 ### 1.2 Thành phần của Apache Spark

<p align="center"><img src="https://viblo.asia/uploads/c3ff2905-9c18-40cf-9319-c4ebcd2acdb2.jpg"/></p>
<p align="center"> <em>Thành phần của Apache Spark</em></p>

<p align="justify"> &nbsp;&nbsp;&nbsp;&nbsp;Thành phần trung của Spark là Spark Core: cung cấp những chức năng cơ bản nhất của Spark như lập lịch cho các tác vụ, quản lý bộ nhớ, fault recovery, tương tác với các hệ thống lưu trữ…Đặc biệt, Spark Core cung cấp API để định nghĩa RDD (Resilient Distributed DataSet) là tập hợp của các item được phân tán trên các node của cluster và có thể được xử lý song song.<\p>

&nbsp;&nbsp;&nbsp;&nbsp;Spark có thể chạy trên nhiều loại Cluster Managers như Hadoop YARN, Apache Mesos hoặc trên chính cluster manager được cung cấp bởi Spark được gọi là Standalone Scheduler.

&nbsp;&nbsp;&nbsp;&nbsp;Spark SQL cho phép truy vấn dữ liệu cấu trúc qua các câu lệnh SQL. Spark SQL có thể thao tác với nhiều nguồn dữ liệu như Hive tables, Parquet, và JSON.

&nbsp;&nbsp;&nbsp;&nbsp;Spark Streaming cung cấp API để dễ dàng xử lý dữ liệu stream,

&nbsp;&nbsp;&nbsp;&nbsp;MLlib Cung cấp rất nhiều thuật toán của học máy như: classification, regression, clustering, collaborative filtering…

&nbsp;&nbsp;&nbsp;&nbsp;GraphX là thư viện để xử lý đồ thị.

&nbsp;&nbsp;&nbsp;&nbsp;Trong các thư viện mà Spark cung cấp thì có 69% người dùng Spark SQL, 62% sử dụng DataFrames, Spark Streaming và MLlib + GraphX là 58%.

### 1.3 Những tính năng nổi bật 

* “Spark as a Service”: Giao diện REST để quản lí (submit, start, stop, xem trạng thái) spark job, spark context.

* Tăng tốc, giảm độ trễ thực thi job xuống mức chỉ tính bằng giây bằng cách tạo sẵn spark context cho các job dùng chung.

* Stop job đang chạy bằng cách stop spark context.

* Bỏ bước upload gói jar lúc start job làm cho job được start nhanh hơn.

* Cung cấp hai cơ chế chạy job đồng bộ và bất đồng bộ.

* Cho phép cache RDD theo tên , tăng tính chia sẻ và sử dụng lại RDD giữa các job.

* Hỗ trợ viết spark job bằng cú pháp SQL.

* Dễ dàng tích hợp với các công cụ báo cáo như: Business Intelligence, Analytics, Data Integration Tools.

### 1.4 Quản lý bộ nhớ 

<div align = "justify">&nbsp;&nbsp;&nbsp;&nbsp; Về bộ nhớ, Spark giải quyết các vấn đề vấn đề xung quanh định nghĩa Resilient Distributed Datasets (RDDs). RDDs hỗ trợ hai kiểu thao tác thao tác: transformations và action. Thao tác chuyển đổi(tranformation) tạo ra dataset từ dữ liệu có sẵn. Thao tác actions trả về giá trị cho chương trình điều khiển (driver program) sau khi thực hiện tính toán trên dataset</div></br>

<div align = "justify">&nbsp;&nbsp;&nbsp;&nbsp; Spark thực hiện đưa các thao tác RDD chuyển đổi vào DAG (Directed Acyclic Graph) và bắt đầu thực hiện. Khi một action được gọi trên RDD, Spark sẽ tạo DAG và chuyển cho DAG scheduler. DAG scheduler chia các thao tác thành các nhóm (stage) khác nhau của các task. Mỗi Stage bao gồm các task dựa trên phân vùng của dữ liệu đầu vào có thể pipline với nhau và có thể thực hiện một cách độc lập trên một máy worker. DAG scheduler sắp xếp các thao tác phù hợp với quá trình thực hiện theo thời gian sao cho tối ưu nhất. Ví dụ: các thao tác map sẽ được đưa vào cùng một stage do không xảy ra shuffle dữ liệu giữa các stage. Kết quả cuối cùng của DAG scheduler là một tập các stage. Các Stages được chuyển cho Task Scheduler. Task Scheduler sẽ chạy các task thông qua cluster manager (Spark Standalone/Yarn/Mesos). Task scheduler không biết về sự phụ thuộc của các stages. Nó chỉ chịu trách nhiệm thực hiện sắp xếp các task một cách tối ưu nhất.</div> </br>

<div align = "justify">&nbsp;&nbsp;&nbsp;&nbsp; Mỗi Worker bao gồm một hoặc nhiều Excuter. Các excuter chịu trách nhiệm thực hiện các task trên các luồng riêng biệt. Việc chia nhỏ các task giúp đem lại hiệu năng cao hơn, giảm thiểu ảnh hưởng của dữ liệu không đối xứng (kích thước các file không đồng đều).

&nbsp;&nbsp;&nbsp;&nbsp; Quá trình Spark xây dựng DAG: Có hai kiểu chuyển đổi có thể áp dụng trên các RDDs đó là chuyển đổi hẹp và chuyển đổi rộng:

– Chuyển đổi hẹp: không yêu cầu xáo trộn dữ liệu vượt qua các phân vùng (partition). Ví dụ như các thao tác map, filter,..

– Chuyển đổi rộng yêu cầu dữ liệu phải xáo trộn. Ví dụ: reduceByKey, sortByKey, groupByKey,…

&nbsp;&nbsp;&nbsp;&nbsp; Các thành phần chính trong quản lý bộ nhớ:

&nbsp;&nbsp;&nbsp;&nbsp; Spark truy cập dữ liệu được lưu trữ ở các nguồn khác nhau như: HDFS, Local Disk, RAM. Cache Manager sử dụng Block Manager để quản lý dữ liệu. Cache Manager quản lý dữ liệu nào được Cache trên RAM, thông thường là dữ liệu được sử dụng thường xuyên nhất, nó cũng có thể được xác định thủ công bằng tay sử dụng phương thức persit hoặc cache. Nếu kích thước RAM không đủ chứa dữ liệu thì dữ liệu sẽ được lưu trữ sang Tachyon và cuối cùng là lưu trữ lên đĩa. Khi dữ liệu(RDD) không được lưu trữ trên RAM, khi có nhu cầu sử dụng đến, chúng sẽ được recompute lại. Nó sử dụng một khái niệm là “storage level” để quản lý cấp độ của lưu trữ của dữ liệu.

### 1.5 Ngôn ngữ 

&nbsp;&nbsp;&nbsp;&nbsp; Lập trình viên có thể viết các ứng dụng Spark bằng nhiều ngôn ngữ khác nhau. Thống kê từ 2014, 84% người dùng sử dụng Scala, trong khi Java và Python cùng là 38% (Người dùng có thể sử dụng nhiều hơn 1 ngôn ngữ trong các ứng dụng của mình). Đến nay, Spark đã hỗ trợ thêm ngôn ngữ R, rất nhanh chóng có tới 18% người dùng R, và Python cũng tăng lên 58%.

## 2. HADOOP MAPREDUCE

### 2.1 Giới thiệu chung

&nbsp;&nbsp;&nbsp;&nbsp; MapReduce là mô hình được thiết kế độc quyền bởi Google, nó có khả năng lập trình xử lý các tập dữ liệu lớn song song và phân tán thuật toán trên 1 cụm máy tính.

<p align="center"><img src="https://contanalytics.files.wordpress.com/2013/12/1.png"/></p>
<p align="center"> <em>Mô hình Hadoop Mapreduce</em></p>

&nbsp;&nbsp;&nbsp;&nbsp; Mapreduce gồm 2 pha : map và reduce.
Hàm Map : Các xử lý một cặp (key, value) để sinh ra một cặp (keyI, valueI) - key và value trung gian. Dữ liệu này input vào hàm Reduce.
Hàm Reduce : Tiếp nhận các (keyI, valueI) và trộn các cặp (keyI, valueI) trung gian , lấy ra các valueI có cùng keyI.

&nbsp;&nbsp;&nbsp;&nbsp; Việc của lập trình viên là quan tâm tới 2 hàm Map và Reduce. Còn các vấn đề khác như : phân chia các dữ liệu đầu vào, lịch trình thực thi các machines, handling các machines failure, quản lý việc giao tiếp giữa các machines là việc của hệ thống run-time.
=> Lập trình viên có thể không có kinh nghiệm về hệ thống song song và phân tán vẫn dễ dàng vận hành một hệ thống phân tán lớn.
Áp dụng mô hình MapReduce chạy trên lượng lớn các machine cỡ hàng ngàn machine và data lên đến mức Terabytes.

&nbsp;&nbsp;&nbsp;&nbsp; Các job sau dễ dàng sử dụng Mapreduce:

* Thống kê số từ khóa xuất hiện trong các documents.
* Thống kê số documents có chứa từ khóa.
* Thống kê số câu match với pattern trong các documents.
* Thống kê số URLs xuất hiện trong các web pages.
* Thống kê số lượt truy cập các URLs.
* Thống kê số từ khóa trên các hostnames.
* Distributed Sort.

### 2.2 Nguyên lý hoạt động

&nbsp;&nbsp;&nbsp;&nbsp; Ý tưởng:
* Chia vấn đề cần xử lý thành các phần nhỏ để xử lý.
* Xử lý các phần nhỏ đó một cách song song và độc lập trên các máy tính phân tán.
* Tổng hợp các kết quả thu được để dưa ra kết quả cuối cùng.

&nbsp;&nbsp;&nbsp;&nbsp; Hoạt động của MapReduce có thể được tóm tắt như sau:
* Đọc dữ liệu đầu vào
* Xử lý dữ liệu đầu vào (thực hiện hàm map)
* Sắp xếp và trộn các kết quả thu được từ các máy tính phân tán thích hợp nhất.
* Tổng hợp các kết quả trung gian thu được ( thực hiện hàm reduce)
* Đưa ra kết quả cuối cùng.

## 3. SỰ KHÁC BIỆT GIỮA APACHE SPARK VÀ HADOOP MAPREDUCE

1. Apache Spark có khả năng nhanh hơn 100 lần so với Hadoop MapReduce.
2. Apache Spark sử dụng RAM và không bị ràng buộc với mô hình hai giai đoạn của Hadoop.
3. Apache Spark hoạt động tốt cho các tập dữ liệu nhỏ hơn, tất cả có thể vừa với RAM của máy chủ.
4. Hadoop hiệu quả hơn về chi phí khi xử lý các tập dữ liệu lớn.
5. Apache Spark bây giờ phổ biến hơn Hadoop MapReduce.

## 4. KẾT LUẬN

&nbsp;&nbsp;&nbsp;&nbsp; Spark có hiệu suất tuyệt vời và hiệu quả cao về chi phí, nhờ xử lý dữ liệu trong bộ nhớ. Nó tương thích với tất cả các nguồn dữ liệu và định dạng tệp của Hadoop, đồng thời có đường cong học tập nhanh hơn, với các API thân thiện có sẵn cho nhiều ngôn ngữ lập trình. Spark thậm chí còn bao gồm khả năng xử lý đồ thị và học máy.

&nbsp;&nbsp;&nbsp;&nbsp; Hadoop MapReduce là một nền tảng hoàn thiện hơn và nó được xây dựng nhằm mục đích xử lý hàng loạt. MapReduce có thể tiết kiệm chi phí hơn Spark vì dữ liệu cực lớn không vừa với bộ nhớ và việc tìm nhân viên có kinh nghiệm trong MapReduce có thể dễ dàng hơn. Hơn nữa, hệ sinh thái MapReduce hiện lớn hơn nhờ có nhiều dự án, công cụ và dịch vụ đám mây hỗ trợ.

&nbsp;&nbsp;&nbsp;&nbsp; Apache Spark là công cụ khá hữu dụng với việc xử dữ liệu lớn, nhưng vẫn có những trường hợp để sử dụng Hadoop MapReduce. Cho dù là Apache Spark hay Hadoop Mapreduce, hai công cụ này đều không thể thiếu trong ngành xử lý dữ liệu lớn hiện nay.</div>

## TÀI LIỆU THAM KHẢO

1. https://www.tutorialspoint.com/apache_spark/apache_spark_introduction.htm
2. https://spark.apache.org
3. https://viblo.asia/p/tong-quan-ve-apache-spark-cho-he-thong-big-data-RQqKLxR6K7z
4. https://hadoop.apache.org/docs/r1.2.1/mapred_tutorial.html
5. Learning Spark by Materi Zaharia, Patrick Wendell, Andy Konwinski, Holden Karau 








